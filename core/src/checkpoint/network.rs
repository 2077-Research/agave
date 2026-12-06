//! Direct demo transport for certified Agave source blocks.
use super::{Batch, PrimaryBlock};
use agave_votor_messages::consensus_message::Block;
use anyhow::{Context, Result, ensure};
use solana_entry::block_component::{
    BlockComponent, BlockFinalizationCert, VersionedBlockFooter, VersionedBlockMarker,
};
use solana_ledger::{
    blockstore::{Blockstore, error::BlockstoreError},
    blockstore_meta::BlockLocation,
    blockstore_options::{AccessType, BlockstoreOptions},
};
use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

pub fn read_ledger(path: &Path) -> Result<Blockstore> {
    Ok(Blockstore::open_with_options(
        path,
        BlockstoreOptions {
            access_type: AccessType::ReadOnly,
            ..BlockstoreOptions::default()
        },
    )?)
}

/// Give each proof service its own view and refresh it only between requests or scans.
pub(super) fn live_ledger(path: &Path, secondary: PathBuf) -> Result<Blockstore> {
    Ok(Blockstore::open_with_options(
        path,
        BlockstoreOptions {
            access_type: AccessType::Secondary(secondary),
            ..BlockstoreOptions::default()
        },
    )?)
}

const MAX_FRAME: usize = 128 * 1024 * 1024;
fn stream_timeout(stream: &TcpStream) -> Result<()> {
    let limit = Some(Duration::from_secs(8));
    stream.set_read_timeout(limit)?;
    stream.set_write_timeout(limit)?;
    Ok(())
}
pub fn connect(peer: SocketAddr) -> Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&peer, Duration::from_secs(3))?;
    stream_timeout(&stream)?;
    Ok(stream)
}
pub fn serve(
    addr: SocketAddr,
    mut handle: impl FnMut(&mut TcpStream) -> Result<()> + Send + 'static,
) -> Result<()> {
    let listener = TcpListener::bind(addr)?;
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut stream = stream;
            if let Err(e) = stream_timeout(&stream).and_then(|_| handle(&mut stream)) {
                log::debug!("checkpoint request: {e:#}");
            }
        }
    });
    Ok(())
}
pub(super) fn write_frame(stream: &mut TcpStream, bytes: &[u8]) -> Result<()> {
    ensure!(bytes.len() <= MAX_FRAME, "oversized checkpoint");
    stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
    stream.write_all(bytes)?;
    Ok(())
}
pub fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    ensure!(size <= MAX_FRAME, "oversized checkpoint");
    let mut raw = Vec::new();
    stream.take(size as u64).read_to_end(&mut raw)?;
    ensure!(raw.len() == size, "incomplete frame");
    Ok(raw)
}
fn path(dir: &Path, head: Block) -> PathBuf {
    dir.join(format!("{}-{}", head.slot, head.block_id))
}
pub fn proof_server(addr: SocketAddr, dir: PathBuf) -> Result<()> {
    serve(addr, move |s| {
        let mut key = [0; 40];
        s.read_exact(&mut key)?;
        let parent = wincode::deserialize_exact(&key)?;
        match fs::read(path(&dir, parent)) {
            Ok(raw) => write_frame(s, &raw),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => write_frame(s, &[]),
            Err(e) => Err(e.into()),
        }
    })
}
pub fn fetch(peer: SocketAddr, head: Block) -> Result<Option<Batch>> {
    let mut stream = connect(peer)?;
    stream.write_all(&wincode::serialize(&head)?)?;
    let raw = read_frame(&mut stream)?;
    if raw.is_empty() {
        return Ok(None);
    }
    Ok(Some(wincode::deserialize_exact(&raw)?))
}
/// Read certificates from completed carrier footers, independently of the
/// rooted execution-proof publisher. Clients authenticate the certificate.
pub fn serve_certificates(addr: SocketAddr, ledger: &Path, secondary: PathBuf) -> Result<()> {
    let mut store = live_ledger(ledger, secondary)?;
    serve(addr, move |s| {
        let mut request = [0; 16];
        s.read_exact(&mut request)?;
        let (after, head): (u64, u64) = wincode::deserialize_exact(&request)?;
        store.catch_up_with_primary()?;
        let result = scan_certificates(&store, after, head)?;
        write_frame(s, &wincode::serialize(&result)?)
    })
}

fn scan_certificates(
    store: &Blockstore,
    after: u64,
    head: u64,
) -> Result<(u64, Option<BlockFinalizationCert>)> {
    let mut scanned = after;
    for (slot, meta) in store.slot_meta_iterator(after.saturating_add(1))? {
        if !meta.is_full() || store.is_dead(slot) {
            continue;
        }
        scanned = slot;
        // Agave sends the footer before the terminal tick. Start on a complete
        // component boundary even when the preceding entries span many FEC sets.
        let start = meta
            .completed_data_indexes
            .iter()
            .rev()
            .nth(2)
            .map_or(meta.replay_fec_set_index, |end| {
                (end + 1).max(meta.replay_fec_set_index)
            });
        let components =
            match store.get_slot_components_with_shred_info(slot, u64::from(start), false) {
                Ok((components, _, _)) => components,
                // A complete shred set can end in Agave's abort marker before replay marks it dead.
                Err(BlockstoreError::BlockAborted(_)) => continue,
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("read certificate carrier {slot} from shred {start}")
                    });
                }
            };
        for component in components {
            if let BlockComponent::BlockMarker(VersionedBlockMarker::V1(marker)) = component
                && let Some(VersionedBlockFooter::V1(footer)) = marker.as_block_footer()
                && let Some(cert) = &footer.block_final_cert
                && cert.slot > head
            {
                return Ok((scanned, Some(cert.clone())));
            }
        }
    }
    Ok((scanned, None))
}

#[cfg(test)]
#[test]
fn certificate_scan_crosses_aborted_carrier() {
    use solana_entry::block_component::BlockFooterV1;
    use solana_ledger::shred::{Shred, Shredder};

    let dir = tempfile::tempdir().unwrap();
    let store = Blockstore::open(dir.path()).unwrap();
    let signer = solana_keypair::Keypair::new();
    let insert = |slot, bytes: &[u8]| {
        let shreds = Shredder::new(slot, 0, 0, 0)
            .unwrap()
            .make_shreds_from_data_slice(
                &signer,
                bytes,
                true,
                Default::default(),
                0,
                0,
                &mut Default::default(),
            )
            .unwrap();
        let data: Vec<_> = shreds.into_iter().filter(Shred::is_data).collect();
        store.insert_shreds(data, true).unwrap();
    };
    insert(2, &0u64.to_le_bytes());
    assert!(matches!(
        store.get_slot_components_with_shred_info(2, 0, false),
        Err(BlockstoreError::BlockAborted(2))
    ));
    assert_eq!(scan_certificates(&store, 1, 0).unwrap(), (2, None));
    let cert = BlockFinalizationCert {
        slot: 1,
        ..BlockFinalizationCert::new_for_tests()
    };
    let footer = VersionedBlockMarker::from_block_footer(BlockFooterV1 {
        bank_hash: Default::default(),
        block_producer_time_nanos: 0,
        block_user_agent: vec![],
        block_final_cert: Some(cert.clone()),
        skip_reward_cert: None,
        notar_reward_cert: None,
    });
    insert(
        3,
        &wincode::serialize(&BlockComponent::BlockMarker(footer)).unwrap(),
    );
    assert_eq!(scan_certificates(&store, 1, 0).unwrap(), (3, Some(cert)));
}

pub fn next_certificate(
    peer: SocketAddr,
    after: u64,
    head: u64,
) -> Result<(u64, Option<BlockFinalizationCert>)> {
    let mut stream = connect(peer)?;
    stream.write_all(&wincode::serialize(&(after, head))?)?;
    Ok(wincode::deserialize_exact(&read_frame(&mut stream)?)?)
}

pub(super) fn blocks(
    store: &Blockstore,
    head: Block,
    cert: &BlockFinalizationCert,
) -> Result<Vec<Block>> {
    let mut cursor = Block {
        slot: cert.slot,
        block_id: cert.block_id,
    };
    let mut blocks = Vec::new();
    while cursor != head {
        ensure!(
            cursor.slot > head.slot
                && store.get_double_merkle_root(cursor.slot, BlockLocation::Original)?
                    == Some(cursor.block_id.to_hash()),
            "broken source ancestry at {}",
            cursor.slot
        );
        blocks.push(cursor);
        let meta = store
            .meta(cursor.slot)?
            .context("missing source metadata")?;
        cursor = Block {
            slot: meta.parent_slot.context("missing source parent")?,
            block_id: meta.parent_block_id.into(),
        };
    }
    blocks.reverse();
    Ok(blocks)
}
pub fn publish(ledger: &Path, dir: &Path, mut head: Block, k: usize, compact:bool) -> Result<()> {
    ensure!(k > 0);
    fs::create_dir_all(dir)?;
    let mut store = live_ledger(ledger, dir.join("reader"))?;
    let mut scanned = head.slot;
    loop {
        store.catch_up_with_primary()?;
        for slot in scanned + 1..=store.max_root() {
            if !store.is_root(slot) {
                continue;
            }
            let (components, _, full) =
                store.get_slot_components_with_shred_info(slot, 0, false)?;
            ensure!(full, "incomplete rooted slot");
            for c in components {
                if let BlockComponent::BlockMarker(VersionedBlockMarker::V1(marker)) = c
                    && let Some(VersionedBlockFooter::V1(footer)) = marker.as_block_footer()
                    && let Some(cert) = &footer.block_final_cert
                    && cert.slot > head.slot
                {
                    let mut chain = blocks(&store, head, cert)?;
                    while chain.len() >= k {
                        let next = chain[k - 1];
                        let bytes=if compact {
                            super::stream::trace("sealed",next);
                            super::stream::Seal{parent:head,last:next,count:k.try_into()?,certificate:cert.clone()}.encode()?
                        } else {
                            wincode::serialize(&Batch{
                                blocks:chain.iter().map(|id|PrimaryBlock::read(&store,id.slot)).collect::<Result<_>>()?,
                                count:k.try_into()?,certificate:cert.clone()
                            })?
                        };
                        let file=path(dir,head);
                        let tmp=file.with_extension("tmp");
                        fs::write(&tmp,bytes)?;
                        fs::rename(tmp, file)?;
                        chain.drain(..k);
                        head = next;
                    }
                }
            }
        }
        scanned = store.max_root();
        thread::sleep(Duration::from_millis(100));
    }
}
pub fn push(peer: SocketAddr, dir: PathBuf, mut head: Block) {
    thread::spawn(move || {
        loop {
            let once = || -> Result<Block> {
                let raw = fs::read(path(&dir, head))?;
                let (last,slot) = if let Some(seal) = super::stream::Seal::decode(&raw)? {
                    (Some(seal.last),seal.last.slot)
                } else {
                    let batch:Batch=wincode::deserialize_exact(&raw)?;
                    (None,batch.blocks[usize::try_from(batch.count)?-1].slot)
                };
                let mut s = connect(peer)?;
                s.write_all(&wincode::serialize(&head)?)?;
                write_frame(&mut s, &raw)?;
                let mut reply = [0; 40];
                s.read_exact(&mut reply)?;
                let next: Block = wincode::deserialize_exact(&reply)?;
                ensure!(
                    next.slot == slot && last.is_none_or(|id|id==next),
                    "unacknowledged checkpoint"
                );
                Ok(next)
            };
            match once() {
                Ok(next) => head = next,
                Err(_) => thread::sleep(Duration::from_millis(100)),
            }
        }
    });
}

pub fn configured_replica() -> Option<std::sync::Arc<crate::validator::CheckpointFactory>> {
    use std::{env, sync::Arc};
    let genesis = PathBuf::from(env::var_os("AGAVE_CHECKPOINT_GENESIS")?);
    Some(Arc::new(move |store, native| {
        let dir = PathBuf::from(env::var("AGAVE_CHECKPOINT_DIR")?);
        let replay = super::PrimaryReplay::from_genesis(&genesis, &dir.join("replay"))?;
        let custody=env::var_os("AGAVE_TURBINE_RECEIVE").map(|_|super::stream::Custody::open(&dir,&replay)).transpose()?;
        let mut replica = super::Replica::new(1, store, dir.join("custody"), replay)?;
        replica.custody=custody.map(Arc::new);
        if let Ok(stall) = env::var("COLLISION_STALL_MS") {
            replica.control = Some(super::control::Voter::open(
                &dir.join("control"),
                env::var("COLLISION_VOTER")?.parse()?,
                Duration::from_millis(stall.parse()?),
            )?);
        }
        replica.restore(native.block_id().map(|block_id|Block {slot:native.slot(),block_id}))?;
        if let Some(custody) = &replica.custody {
            let source = super::replay::SourceReplay::start(
                &dir, replica.replay.lock().unwrap().clone(), custody.clone(), replica.control.is_some(),
            )?;
            let history = replica.history.lock().unwrap();
            if let Some(root) = history.root {
                let state = history.blocks[&root];
                source.prune(state.source, state.recovering);
            }
            drop(history);
            replica.source = Some(source);
        }
        let replica = Arc::new(replica);
        let inbox = replica.clone();
        #[cfg(feature = "handover-test")]
        let seal_limit = env::var_os("AGAVE_TEST_SEAL_LIMIT").map(PathBuf::from);
        serve(env::var("AGAVE_CHECKPOINT_LISTEN")?.parse()?, move |s| {
            let mut parent = [0; 40];
            s.read_exact(&mut parent)?;
            let parent: Block = wincode::deserialize_exact(&parent)?;
            let raw = read_frame(s)?;
            let next = if inbox.custody.is_some() {
                let seal = super::stream::Seal::decode(&raw)?.context("expected compact source seal")?;
                #[cfg(feature = "handover-test")]
                if let Some(path) = &seal_limit {
                    match fs::read_to_string(path) {
                        Ok(limit) => ensure!(
                            parent.slot < limit.trim().parse::<u64>()?,
                            "checkpoint beyond fixture boundary"
                        ),
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                        Err(err) => return Err(err.into()),
                    }
                }
                seal.tip(parent, &inbox.replay.lock().unwrap())?;
                #[cfg(feature = "handover-test")]
                super::stream::trace_pair("offered", seal.last, parent);
                seal.last
            } else {
                let checked = inbox
                    .replay
                    .lock()
                    .unwrap()
                    .verify(parent, wincode::deserialize_exact(&raw)?)?;
                checked.blocks.last().context("empty checkpoint")?.0
            };
            inbox.offer(parent, Arc::new(raw));
            s.write_all(&wincode::serialize(&next)?)?;
            Ok(())
        })?;
        if replica.control.is_some() {
            let receiver = replica.clone();
            serve(env::var("AGAVE_CONTROL_LISTEN")?.parse()?, move |s| {
                let mut op = [0];
                s.read_exact(&mut op)?;
                match op[0] {
                    0 => {
                        let mut ballot = [0; 138];
                        s.read_exact(&mut ballot)?;
                        receiver
                            .control
                            .as_ref()
                            .unwrap()
                            .accept_observation(&ballot)?;
                    }
                    1 => {
                        let mut head = [0; 40];
                        s.read_exact(&mut head)?;
                        let result = receiver.submit_send(wincode::deserialize_exact(&head)?, read_frame(s)?);
                        if let Err(e) = result {
                            if e.downcast_ref::<std::io::Error>().is_some_and(|e|e.kind()==std::io::ErrorKind::WouldBlock) {
                                s.write_all(&[2])?; // Retry after native transaction buffer backpressure.
                                return Ok(());
                            }
                            return Err(e);
                        }
                    }
                    _ => anyhow::bail!("unknown control request"),
                }
                s.write_all(&[1])?;
                Ok(())
            })?;
            for peer in env::var("AGAVE_CONTROL_PEERS")?
                .split(',')
                .map(str::parse)
                .collect::<Result<Vec<SocketAddr>, _>>()?
            {
                let voter = replica.clone();
                thread::spawn(move || {
                    let mut sent = Vec::new();
                    loop {
                        thread::sleep(Duration::from_millis(50));
                        let Some(raw) = voter.control.as_ref().unwrap().signed_observation() else {
                            continue;
                        };
                        if sent == raw {
                            continue;
                        }
                        let deliver = || -> Result<()> {
                            let mut s = connect(peer)?;
                            s.write_all(&[0])?;
                            s.write_all(&raw)?;
                            let mut ack = [0];
                            s.read_exact(&mut ack)?;
                            ensure!(ack == [1]);
                            Ok(())
                        };
                        if deliver().is_ok() {
                            sent = raw;
                        }
                    }
                });
            }
        }
        Ok(replica)
    }))
}
