//! Compact Votor checkpoints and durable original-shred custody.
use {
    super::{Batch, PrimaryBlock, PrimaryReplay, VerifiedBatch, network},
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    solana_entry::block_component::BlockFinalizationCert,
    solana_ledger::{blockstore::Blockstore, blockstore_meta::BlockLocation},
    solana_runtime::validated_block_finalization::ValidatedBlockFinalizationCert,
    std::{
        fs::{self, File},
        io::{Read, Write},
        net::SocketAddr,
        path::{Path, PathBuf},
        sync::{
            Mutex,
            mpsc::{SyncSender, sync_channel},
        },
        thread,
    },
    wincode::{SchemaRead, SchemaWrite},
};

const MAGIC: &[u8] = b"AGVSEAL1";

#[derive(SchemaRead, SchemaWrite)]
pub struct Seal {
    pub parent: Block,
    pub last: Block,
    pub count: u32,
    pub certificate: BlockFinalizationCert,
}
impl Seal {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = MAGIC.to_vec();
        wincode::serialize_into(&mut bytes, self)?;
        Ok(bytes)
    }
    pub fn decode(bytes: &[u8]) -> Result<Option<Self>> {
        bytes
            .strip_prefix(MAGIC)
            .map(|s| Ok(wincode::deserialize_exact(s)?))
            .transpose()
    }
    pub fn tip(&self, parent: Block, replay: &PrimaryReplay) -> Result<Block> {
        ensure!(
            self.parent == parent
                && self.count > 0
                && self.last.slot > parent.slot
                && self.last.slot <= self.certificate.slot,
            "invalid compact checkpoint range"
        );
        Ok(ValidatedBlockFinalizationCert::try_from_footer(
            self.certificate.clone(),
            &replay.authority_bank(parent),
            replay.version,
        )?
        .block())
    }
    pub fn verify(
        self,
        parent: Block,
        replay: &PrimaryReplay,
        mut read: impl FnMut(Block) -> Result<Original>,
    ) -> Result<VerifiedBatch> {
        let mut id = self.tip(parent, replay)?;
        let mut blocks = Vec::new();
        while id != parent {
            ensure!(id.slot > parent.slot, "wrong source ancestry");
            let original = read(id)?;
            ensure!(
                original.data.slot == id.slot && original.parent.slot < id.slot,
                "invalid original parent"
            );
            blocks.push(original.data);
            id = original.parent;
        }
        blocks.reverse();
        let verified = replay.verify(
            parent,
            Batch {
                blocks,
                count: self.count,
                certificate: self.certificate,
            },
        )?;
        ensure!(
            verified.blocks.last().map(|b| b.0) == Some(self.last),
            "wrong checkpoint range end"
        );
        Ok(verified)
    }
}

#[derive(SchemaRead, SchemaWrite)]
pub struct Original {
    pub parent: Block,
    pub data: PrimaryBlock,
}
impl Original {
    pub(super) fn from_store(store: &Blockstore, id: Block) -> Result<Self> {
        let (meta, shreds) = store
            .get_complete_block_by_id(id.slot, id.block_id.to_hash())?
            .context("missing complete original")?;
        Ok(Self {
            parent: Block {
                slot: meta.parent_slot.context("unknown parent")?,
                block_id: meta.parent_block_id.into(),
            },
            data: PrimaryBlock {
                slot: id.slot,
                shreds: shreds
                    .into_iter()
                    .map(|s| s.payload().as_ref().to_vec())
                    .collect(),
            },
        })
    }
}

fn path(dir: &Path, id: Block) -> PathBuf {
    dir.join(format!("{}-{}", id.slot, id.block_id))
}
pub(super) fn retain(dir: &Path, id: Block, bytes: &[u8]) -> Result<bool> {
    let dest = path(dir, id);
    let mut added = false;
    if !dest.exists() {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let tmp = dir.join(format!(
            ".{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut f = File::create_new(&tmp)?;
        let result = (|| -> Result<()> {
            f.write_all(bytes)?;
            f.sync_all()?;
            match fs::hard_link(&tmp, dest) {
                Ok(()) => added = true,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
            Ok(())
        })();
        let _ = fs::remove_file(tmp);
        result?;
    }
    File::open(dir)?.sync_all()?;
    Ok(added)
}
pub fn serve(
    addr: SocketAddr,
    egress: &'static str,
    read: impl Fn(Block) -> Result<Vec<u8>> + Send + Sync + 'static,
) -> Result<()> {
    network::serve(addr, move |s| {
        let mut key = [0; 40];
        s.read_exact(&mut key)?;
        let id = wincode::deserialize_exact(&key)?;
        let raw = read(id).unwrap_or_default();
        network::write_frame(s, &raw)?;
        if !raw.is_empty() {
            solana_turbine::block_stream::trace_egress(egress, raw.len() + 4, 0);
        }
        Ok(())
    })
}
pub fn serve_source(addr: SocketAddr, ledger: &Path, secondary: PathBuf) -> Result<()> {
    let store = Mutex::new(network::live_ledger(ledger, secondary)?);
    let budget = solana_turbine::block_stream::SourceBudget::from_env()?.map(Mutex::new);
    serve(addr, "lan-original", move |id| {
        let original = {
            let mut store = store.lock().unwrap();
            store.catch_up_with_primary()?;
            Original::from_store(&store, id)?
        };
        let raw = wincode::serialize(&original)?;
        if let Some(budget) = &budget {
            let delay = budget.lock().unwrap().reserve(raw.len() + 4)?;
            thread::sleep(delay);
        }
        Ok(raw)
    })
}
pub fn fetch(peer: SocketAddr, id: Block) -> Result<Original> {
    let mut s = network::connect(peer)?;
    s.write_all(&wincode::serialize(&id)?)?;
    let bytes = network::read_frame(&mut s)?;
    ensure!(!bytes.is_empty(), "original unavailable at peer");
    Ok(wincode::deserialize_exact(&bytes)?)
}

pub struct Custody {
    dir: PathBuf,
    pub(super) ledger: std::sync::Arc<Blockstore>,
    pub(super) arrivals: crossbeam_channel::Receiver<Block>,
    pub(super) notify: crossbeam_channel::Sender<()>,
    repair: SyncSender<Block>,
    pub(super) updates: crossbeam_channel::Receiver<()>,
    _paired: Option<super::pair::quic::Listener>,
}
impl Custody {
    pub fn open(base: &Path, replay: &PrimaryReplay) -> Result<Self> {
        use std::env;
        let dir = base.join("originals");
        fs::create_dir_all(&dir)?;
        File::open(base)?.sync_all()?;
        let store = dir.clone();
        serve(
            env::var("AGAVE_SOURCE_LISTEN")?.parse()?,
            "wan-original",
            move |id| Ok(fs::read(path(&store, id))?),
        )?;
        let peers: Vec<SocketAddr> = env::var("AGAVE_SOURCE_PEERS")?
            .split(',')
            .map(str::parse)
            .collect::<Result<_, _>>()?;
        let turbine = env::var_os("AGAVE_TURBINE_RECEIVE");
        let paired = env::var("AGAVE_PAIR_LISTEN").ok();
        ensure!(
            turbine.is_some() != paired.is_some(),
            "select one original stream transport"
        );
        let hold = env::var_os("AGAVE_STREAM_HOLD").map(PathBuf::from);
        // Slot numbers can skip. The injected gap is the second actual block
        // on a candidate chain descending from the registered genesis.
        let held = hold
            .as_ref()
            .map(|_| std::sync::Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new())));
        let withheld = held.clone();
        let anchor = replay.anchor();
        let store = dir.clone();
        let (notify, updates) = crossbeam_channel::bounded(1);
        let received = notify.clone();
        let (arrived, arrivals) = crossbeam_channel::unbounded();
        let streamed = arrived.clone();
        let ledger = std::sync::Arc::new(Blockstore::open(&base.join("stream-ledger"))?);
        let paired_listener = if let Some(paired) = paired {
            super::pair::receive(
                paired.parse()?,
                dir.clone(),
                replay.banks(),
                replay.version,
                arrived.clone(),
                notify.clone(),
            )?
        } else {
            None
        };
        if let Some(roster) = turbine {
            let receiver = solana_turbine::block_stream::Receiver::open(
                Path::new(&roster),
                env::var("AGAVE_STREAM_ID")?.parse()?,
            )?;
            receiver.start(
                replay.banks(),
                replay.schedule.clone(),
                replay.version,
                ledger.clone(),
                move |ledger, slot| {
                    let save = || -> Result<()> {
                        let id = Block {
                            slot,
                            block_id: ledger
                                .get_double_merkle_root(slot, BlockLocation::Original)?
                                .context("missing complete block ID")?
                                .into(),
                        };
                        if let Some(held) = &withheld
                            && let Some(parent) = ledger.meta(slot)?.and_then(|m| m.parent_slot)
                            && parent != anchor.slot
                            && ledger.meta(parent)?.is_some_and(|m| {
                                m.parent_slot == Some(anchor.slot)
                                    && m.parent_block_id == anchor.block_id.to_hash()
                            })
                        {
                            if held.lock().unwrap().insert(id) {
                                trace("withheld", id);
                            }
                            return Ok(());
                        }
                        if !path(&store, id).exists() {
                            let bytes = wincode::serialize(&Original::from_store(ledger, id)?)?;
                            if retain(&store, id, &bytes)? {
                                trace("received", id);
                                let _ = streamed.send(id);
                                let _ = received.try_send(());
                            }
                        }
                        Ok(())
                    };
                    if let Err(e) = save() {
                        log::debug!("source custody: {e:#}")
                    }
                },
            )?;
        }
        let store = dir.clone();
        let banks = replay.banks();
        let version = replay.version;
        let repaired = notify.clone();
        let (repair, queue) = sync_channel::<Block>(32);
        thread::Builder::new()
            .name("source-repair".into())
            .spawn(move || {
                while let Ok(id) = queue.recv() {
                    if path(&store, id).exists()
                        || (hold.as_ref().is_some_and(|p| p.exists())
                            && held
                                .as_ref()
                                .is_some_and(|v| v.lock().unwrap().contains(&id)))
                    {
                        continue;
                    }
                    for &peer in &peers {
                        let attempt = || -> Result<()> {
                            let original = fetch(peer, id)?;
                            let bytes = wincode::serialize(&original)?;
                            ensure!(
                                original
                                    .data
                                    .authenticate(original.parent, &banks.root(), version)?
                                    .0
                                    == id,
                                "wrong repair original"
                            );
                            if retain(&store, id, &bytes)? {
                                trace("repaired", id);
                                let _ = arrived.send(id);
                                let _ = repaired.try_send(());
                            }
                            Ok(())
                        };
                        if attempt().is_ok() {
                            break;
                        }
                    }
                }
            })?;
        Ok(Self {
            dir,
            repair,
            updates,
            notify,
            arrivals,
            ledger,
            _paired: paired_listener,
        })
    }
    fn open_original(&self, id: Block) -> Result<File> {
        File::open(path(&self.dir, id)).map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                let _ = self.repair.try_send(id);
                trace("missing", id);
            }
            err.into()
        })
    }
    pub(super) fn parent(&self, id: Block) -> Result<Block> {
        let mut header = [0; 40];
        self.open_original(id)?.read_exact(&mut header)?;
        let parent: Block = wincode::deserialize_exact(&header)?;
        ensure!(parent.slot < id.slot, "invalid source parent");
        Ok(parent)
    }
    pub fn read(&self, id: Block) -> Result<Original> {
        let mut bytes = Vec::new();
        self.open_original(id)?.read_to_end(&mut bytes)?;
        Ok(wincode::deserialize_exact(&bytes)?)
    }
    pub fn sync(&self) -> Result<()> {
        Ok(File::open(&self.dir)?.sync_all()?)
    }
}

pub fn trace(event: &str, id: Block) {
    trace_event(event, id, None)
}
pub fn trace_pair(event: &str, id: Block, related: Block) {
    trace_event(event, id, Some(related))
}
pub(crate) fn trace_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("AGAVE_STREAM_TRACE").is_some())
}
fn trace_event(event: &str, id: Block, related: Option<Block>) {
    if trace_enabled() {
        let other = related
            .map(|b| format!(" {} {}", b.slot, b.block_id))
            .unwrap_or_default();
        eprintln!(
            "TURBINE {} {event} {} {}{other}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            id.slot,
            id.block_id
        );
    }
}
