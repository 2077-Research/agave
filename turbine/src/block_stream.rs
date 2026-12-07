//! Secondary Turbine tree for original, leader-signed source shreds.
use {
    crate::{
        broadcast_stage::BroadcastStage,
        cluster_nodes::{ClusterNodes, DATA_PLANE_FANOUT, stream_tree},
        retransmit_stage::RetransmitStage,
    },
    crossbeam_channel::{Sender, bounded},
    solana_ledger::shred::Shred,
    solana_net_utils::SocketAddrSpace,
    solana_pubkey::Pubkey,
    std::{
        fs::{File, OpenOptions},
        io::{self, Read, Seek, Write},
        net::{SocketAddr, UdpSocket},
        path::Path,
        sync::OnceLock,
        thread,
        time::Duration,
    },
};

type Member = (Pubkey, u64, SocketAddr);

pub fn trace_egress(kind: &str, bytes: usize, queue: usize) {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    if bytes != 0 && *ENABLED.get_or_init(|| std::env::var_os("AGAVE_EGRESS_TRACE").is_some()) {
        eprintln!("SOURCE_BYTES {kind} {bytes} {queue}");
    }
}

/// A shared budget for cross-tier original payloads in single-host experiments.
/// Each producer opens the same file independently. The lock covers only the
/// reservation, leaving transmission and waiting outside the critical section.
pub struct SourceBudget {
    file: File,
    bits_per_second: std::num::NonZeroU64,
}

impl SourceBudget {
    pub fn from_env() -> io::Result<Option<Self>> {
        let Some(path) = std::env::var_os("AGAVE_SITE_QUEUE") else {
            return Ok(None);
        };
        let bits_per_second = std::env::var("AGAVE_SITE_BPS")
            .map_err(io::Error::other)?
            .parse()
            .map_err(io::Error::other)?;
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        Ok(Some(Self {
            file,
            bits_per_second,
        }))
    }

    pub fn limit(&mut self, bytes: usize) -> io::Result<()> {
        thread::sleep(self.reserve(bytes)?);
        Ok(())
    }

    pub fn reserve(&mut self, bytes: usize) -> io::Result<Duration> {
        let duration =
            (bytes as u128 * 8_000_000_000).div_ceil(u128::from(self.bits_per_second.get()));
        let duration = u64::try_from(duration).map_err(io::Error::other)?;
        self.file.lock()?;
        let reserve = || -> io::Result<u64> {
            self.file.rewind()?;
            let mut next = [0; 8];
            self.file.read_exact(&mut next)?;
            let end = u64::from_le_bytes(next)
                .max(monotonic_ns()?)
                .saturating_add(duration);
            self.file.rewind()?;
            self.file.write_all(&end.to_le_bytes())?;
            Ok(end)
        };
        let mut reserve = reserve;
        let end = reserve();
        self.file.unlock()?;
        Ok(Duration::from_nanos(end?.saturating_sub(monotonic_ns()?)))
    }
}

#[cfg(unix)]
fn monotonic_ns() -> io::Result<u64> {
    let mut clock = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // `clock` is initialized by clock_gettime when it succeeds.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, clock.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let clock = unsafe { clock.assume_init() };
    Ok(clock.tv_sec as u64 * 1_000_000_000 + clock.tv_nsec as u64)
}

#[cfg(not(unix))]
fn monotonic_ns() -> io::Result<u64> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "shared source budget requires Unix",
    ))
}

fn roster(path: &Path) -> io::Result<Vec<Member>> {
    let mut members = Vec::new();
    for line in std::fs::read_to_string(path)?.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        let invalid =
            || io::Error::other("expected unique validator pubkey, positive stake and UDP address");
        let [key, stake, addr] = fields.as_slice() else {
            return Err(invalid());
        };
        let member: Member = (
            key.parse().map_err(|_| invalid())?,
            stake.parse().map_err(|_| invalid())?,
            addr.parse().map_err(|_| invalid())?,
        );
        if member.1 == 0
            || members
                .iter()
                .any(|m: &Member| m.0 == member.0 || m.2 == member.2)
        {
            return Err(invalid());
        }
        members.push(member);
    }
    if members.is_empty() {
        return Err(io::Error::other("empty stream roster"));
    }
    Ok(members)
}

pub(crate) fn publish(leader: Pubkey, shreds: &[Shred]) {
    static SENDER: OnceLock<Option<Sender<Vec<Shred>>>> = OnceLock::new();
    let Some(tx) = SENDER.get_or_init(|| {
        let path = std::env::var_os("AGAVE_TURBINE_PUBLISH")?;
        let trace = std::env::var_os("AGAVE_STREAM_TRACE").is_some();
        let members = roster(Path::new(&path)).expect("invalid WAN stream roster");
        let tree = stream_tree::<BroadcastStage>(leader, &members);
        let socket = UdpSocket::bind("0.0.0.0:0").expect("source stream socket");
        let mut budget = SourceBudget::from_env().expect("invalid shared source budget");
        let (send, recv) = bounded::<Vec<Shred>>(32);
        thread::Builder::new()
            .name("source-turbine".into())
            .spawn(move || {
                while let Ok(batch) = recv.recv() {
                    let queue = recv.len() + 1;
                    if let Some(budget) = &mut budget
                        && let Err(error) = budget.limit(
                            batch
                                .iter()
                                .map(|shred| shred.payload().as_ref().len())
                                .sum(),
                        )
                    {
                        log::warn!("source budget: {error}");
                        continue;
                    }
                    let mut sent = 0;
                    for shred in batch {
                        if trace && shred.is_data() && shred.index() == 0 {
                            eprintln!(
                                "TURBINE {} produce {} -",
                                std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap()
                                    .as_nanos(),
                                shred.slot()
                            );
                        }
                        if let Some(peer) = tree.get_broadcast_peer(&shred.id())
                            && let Some(addr) = peer.tvu(solana_gossip::contact_info::Protocol::UDP)
                            && let Ok(bytes) = socket.send_to(shred.payload().as_ref(), addr)
                        {
                            sent += bytes;
                        }
                    }
                    trace_egress("lan-turbine", sent, queue);
                }
            })
            .expect("source stream worker");
        Some(send)
    }) else {
        return;
    };
    if !tx.is_full() {
        let _ = tx.try_send(shreds.to_vec());
    }
}

pub struct Receiver {
    socket: UdpSocket,
    tree: ClusterNodes<RetransmitStage>,
}

impl Receiver {
    pub fn open(path: &Path, local: Pubkey) -> io::Result<Self> {
        let members = roster(path)?;
        let addr = members
            .iter()
            .find(|m| m.0 == local)
            .ok_or_else(|| io::Error::other("WAN validator absent from stream roster"))?
            .2;
        Ok(Self {
            socket: solana_net_utils::sockets::bind_to_with_config(
                addr.ip(),
                addr.port(),
                solana_net_utils::sockets::SocketConfiguration::default()
                    .recv_buffer_size(Some(4 * 1024 * 1024)),
            )?,
            tree: stream_tree(local, &members),
        })
    }

    pub fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.socket.recv(buf)
    }

    /// Caller verifies the original leader signature before forwarding.
    pub fn relay(&self, leader: &Pubkey, shred: &Shred) -> io::Result<usize> {
        let (_, addrs) = self
            .tree
            .get_retransmit_addrs(
                leader,
                &shred.id(),
                DATA_PLANE_FANOUT,
                &SocketAddrSpace::new(true),
            )
            .map_err(io::Error::other)?;
        let mut sent = 0;
        for addr in addrs {
            sent += self.socket.send_to(shred.payload().as_ref(), addr)?;
        }
        Ok(sent)
    }
}

/// Use the same erasure recovery and slot metadata as Agave's window service.
/// Disk insertion runs independently of packet reception and relay.
impl Receiver {
    pub fn start(
        self,
        banks: solana_runtime::bank_forks::SharableBanks,
        schedules: std::sync::Arc<solana_ledger::leader_schedule_cache::LeaderScheduleCache>,
        version: u16,
        store: std::sync::Arc<solana_ledger::blockstore::Blockstore>,
        complete: impl Fn(&solana_ledger::blockstore::Blockstore, u64) + Send + 'static,
    ) -> io::Result<()> {
        use {
            agave_worker_pool::{WorkerPool, WorkerPoolConfig},
            solana_ledger::{
                blockstore_meta::BlockLocation,
                shred::filter::{ShredBatch, ShredRecoveryContext},
                sigverify_shreds::VerifiedShred,
            },
            std::sync::Arc,
        };
        let receiver = Arc::new(self);
        let sender = receiver.clone();
        let source_schedules = schedules.clone();
        let pool = WorkerPool::spawn(
            WorkerPoolConfig::new("sourceRecovery", std::num::NonZeroUsize::MIN),
            move |_| {
                let sender = sender.clone();
                let schedules = source_schedules.clone();
                move |batch: ShredBatch| {
                    let mut sent = 0;
                    for bytes in batch {
                        if let Ok(shred) = Shred::new_from_serialized_shred(bytes)
                            && let Some(key) =
                                schedules.slot_leader_at(shred.slot(), None).map(|v| v.id)
                            && shred.verify(&key)
                            && let Ok(bytes) = sender.relay(&key, &shred)
                        {
                            sent += bytes;
                        }
                    }
                    trace_egress("wan-turbine-relay", sent, 0);
                }
            },
        )?;
        let mut recovery = ShredRecoveryContext::new(Arc::new(pool), banks.root(), version);
        let (stage, queue) = bounded::<VerifiedShred>(8192);
        thread::Builder::new()
            .name("source-custody".into())
            .spawn(move || {
                let mut pinned = store.new_pinnable_slice();
                let mut batch = store.get_write_batch();
                while let Ok(first) = queue.recv() {
                    recovery.maybe_update(banks.root());
                    let shreds: Vec<_> = std::iter::once(first)
                        .chain(queue.try_iter().take(255))
                        .collect();
                    let slots: std::collections::BTreeSet<_> =
                        shreds.iter().map(|s| s.shred.slot()).collect();
                    match store.insert_shreds_at_location_handle_duplicate(
                        shreds,
                        false,
                        &mut recovery,
                        &mut pinned,
                        &mut batch,
                        &|_| {},
                        &mut Default::default(),
                    ) {
                        Ok(_) => {
                            for slot in slots {
                                if store.is_full(slot) {
                                    complete(&store, slot)
                                }
                            }
                        }
                        Err(e) => log::warn!("source Turbine insertion: {e}"),
                    }
                }
            })?;
        thread::Builder::new()
            .name("source-receive".into())
            .spawn(move || {
                let mut buf = [0; 2048];
                let mut signatures = lru::LruCache::new(std::num::NonZeroUsize::new(256).unwrap());
                while let Ok(n) = receiver.recv(&mut buf) {
                    let Ok(shred) = Shred::new_from_serialized_shred(buf[..n].to_vec()) else {
                        continue;
                    };
                    let Some(leader) = schedules.slot_leader_at(shred.slot(), None).map(|v| v.id)
                    else {
                        continue;
                    };
                    if shred.version() != version || shred.sanitize().is_err() {
                        continue;
                    }
                    let Ok(merkle_root) = shred.merkle_root() else {
                        continue;
                    };
                    let key = (leader, merkle_root, *shred.signature());
                    if !signatures.contains(&key) {
                        if !shred.verify(&leader) {
                            continue;
                        }
                        signatures.put(key, ());
                    }
                    if let Ok(bytes) = receiver.relay(&leader, &shred) {
                        trace_egress("wan-turbine-relay", bytes, 0);
                    }
                    let _ = stage.try_send(VerifiedShred {
                        shred,
                        is_repaired: false,
                        location: BlockLocation::Original,
                        merkle_root,
                    });
                }
            })?;
        Ok(())
    }
}
