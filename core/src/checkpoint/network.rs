//! Direct demo transport for certified Agave source blocks.
use {
    super::{Batch, Cadence, OfferDecision, PrimaryBlock, Replica, stream},
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    solana_entry::block_component::{
        BlockComponent, BlockFinalizationCert, VersionedBlockFooter, VersionedBlockMarker,
    },
    solana_ledger::{
        blockstore::{Blockstore, error::BlockstoreError},
        blockstore_meta::BlockLocation,
        blockstore_options::{AccessType, BlockstoreOptions},
    },
    std::{
        fs,
        io::{self, Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        path::{Path, PathBuf},
        sync::{Arc, Condvar, Mutex},
        thread,
        time::Duration,
    },
    tokio::sync::Semaphore,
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

pub(super) const MAX_FRAME: usize = 128 * 1024 * 1024;
const TCP_CONNECTIONS: usize = 8;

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
    handle: impl Fn(&mut TcpStream) -> Result<()> + Send + Sync + 'static,
) -> Result<()> {
    serve_listener(TcpListener::bind(addr)?, TCP_CONNECTIONS, handle)
}

pub(super) fn serve_listener(
    listener: TcpListener,
    max_connections: usize,
    handle: impl Fn(&mut TcpStream) -> Result<()> + Send + Sync + 'static,
) -> Result<()> {
    let connections = Arc::new(Semaphore::new(max_connections));
    let handle = Arc::new(handle);
    thread::Builder::new()
        .name("checkpoint-listener".into())
        .spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let Ok(permit) = connections.clone().try_acquire_owned() else {
                    // Close excess connections so retrying clients can reconnect.
                    continue;
                };
                let handle = handle.clone();
                let worker = thread::Builder::new()
                    .name("checkpoint-connection".into())
                    .spawn(move || {
                        let _permit = permit;
                        if let Err(error) =
                            stream_timeout(&stream).and_then(|_| handle(&mut stream))
                        {
                            log::debug!("checkpoint request: {error:#}");
                        }
                    });
                if let Err(error) = worker {
                    log::warn!("cannot start checkpoint connection: {error}");
                }
            }
        })?;
    Ok(())
}
pub(super) fn write_frame(stream: &mut TcpStream, bytes: &[u8]) -> Result<()> {
    ensure!(bytes.len() <= MAX_FRAME, "oversized checkpoint");
    stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
    stream.write_all(bytes)?;
    Ok(())
}
pub fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>> {
    read_frame_limit(stream, MAX_FRAME)
}

fn read_frame_limit(stream: &mut impl Read, limit: usize) -> Result<Vec<u8>> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    ensure!(size <= limit, "oversized checkpoint");
    read_payload(stream, size)
}

pub(super) fn read_payload(stream: &mut impl Read, size: usize) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    stream.take(size as u64).read_to_end(&mut raw)?;
    if raw.len() != size {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete frame").into());
    }
    Ok(raw)
}

#[cfg(test)]
#[test]
fn interrupted_proof_frame_is_a_retryable_read_error() {
    let error = read_frame_limit(&mut &[0, 0, 0, 2, 1][..], 2).unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::UnexpectedEof,
    );
}

#[cfg(test)]
#[test]
fn checkpoint_listener_services_a_request_while_another_is_pending() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let (started, workers) = crossbeam_channel::bounded(2);
    serve_listener(listener, TCP_CONNECTIONS, move |socket| {
        started.send(())?;
        let mut request = [0];
        socket.read_exact(&mut request)?;
        socket.write_all(&request)?;
        Ok(())
    })?;
    let mut first = connect(addr)?;
    workers.recv_timeout(Duration::from_secs(3))?;

    let mut second = connect(addr)?;
    workers.recv_timeout(Duration::from_secs(3))?;
    for (socket, request) in [(&mut second, [2]), (&mut first, [1])] {
        socket.set_read_timeout(Some(Duration::from_secs(3)))?;
        socket.write_all(&request)?;
        let mut reply = [0];
        socket.read_exact(&mut reply)?;
        assert_eq!(reply, request);
    }
    Ok(())
}

// A relayed seal carries only the bounded native certificate and the range.
const MAX_SEAL: usize = 64 * 1024;

fn receive_offer(
    replica: &Replica,
    parent: Block,
    raw: Vec<u8>,
    event: &str,
) -> Result<(Block, OfferDecision)> {
    ensure!(raw.len() <= MAX_SEAL, "oversized compact checkpoint");
    let seal = stream::Seal::decode(&raw)?.context("expected compact source seal")?;
    ensure!(seal.parent == parent, "wrong compact checkpoint parent");
    if let Err(decision) = replica.offer_head(&replica.history.lock().unwrap(), parent) {
        return Ok((seal.last, decision));
    }
    ensure!(
        replica.cadence.is_none() || seal.count == 1,
        "adaptive cadence requires one-block offers"
    );
    seal.tip(parent, &replica.replay.lock().unwrap())?;
    let decision = replica.offer(parent, seal.last, Arc::new(raw));
    if decision == OfferDecision::Retained
        || (event == "offered" && decision == OfferDecision::Known)
    {
        stream::trace_pair(event, seal.last, parent);
    }
    Ok((seal.last, decision))
}

#[derive(Debug, PartialEq, Eq, wincode::SchemaRead, wincode::SchemaWrite)]
enum DeclinedOffer {
    Busy,
    Superseded(Block),
    Closed,
}

// Successful replies retain the existing 40-byte block ID format. An offer
// always ends after its parent, so a zero block can mark a refusal.
const DECLINED_OFFER: [u8; 40] = [0; 40];

fn reply_to_offer(mut reply: impl Write, tip: Block, decision: OfferDecision) -> Result<()> {
    let declined = match decision {
        OfferDecision::Retained | OfferDecision::Known => {
            reply.write_all(&wincode::serialize(&tip)?)?;
            return Ok(());
        }
        OfferDecision::Busy => DeclinedOffer::Busy,
        OfferDecision::Superseded(head) => DeclinedOffer::Superseded(head),
        OfferDecision::Closed => DeclinedOffer::Closed,
    };
    let bytes = wincode::serialize(&declined)?;
    reply.write_all(&DECLINED_OFFER)?;
    reply.write_all(&[bytes.len().try_into()?])?;
    reply.write_all(&bytes)?;
    Ok(())
}

fn read_offer_reply(mut reply: impl Read) -> Result<std::result::Result<Block, DeclinedOffer>> {
    let mut prefix = [0; 40];
    reply.read_exact(&mut prefix)?;
    if prefix != DECLINED_OFFER {
        return Ok(Ok(wincode::deserialize_exact(&prefix)?));
    }
    let mut len = [0];
    reply.read_exact(&mut len)?;
    let mut bytes = vec![0; usize::from(len[0])];
    reply.read_exact(&mut bytes)?;
    Ok(Err(wincode::deserialize_exact(&bytes)?))
}

fn repair_offers(
    replica: &Arc<Replica>,
    listen: SocketAddr,
    peers: Vec<SocketAddr>,
    sources: Vec<SocketAddr>,
) -> Result<()> {
    ensure!(
        replica.custody.is_some(),
        "checkpoint offer repair requires streamed originals"
    );
    let service = Arc::downgrade(replica);
    serve(listen, move |socket| {
        let mut request = [0; 40];
        socket.read_exact(&mut request)?;
        let parent = wincode::deserialize_exact(&request)?;
        let replica = service
            .upgrade()
            .context("checkpoint replica has stopped")?;
        let ready = replica.ready_offer(parent);
        write_frame(
            socket,
            ready.as_ref().map_or(&[], |offer| offer.bytes.as_slice()),
        )
    })?;
    for (peer, is_source) in peers
        .into_iter()
        .map(|peer| (peer, false))
        .chain(sources.into_iter().map(|peer| (peer, true)))
    {
        let replica = Arc::downgrade(replica);
        let (interval, event) = if is_source {
            (Duration::from_millis(500), "offer-rerequested")
        } else {
            (Duration::from_millis(30), "offer-repaired")
        };
        #[cfg(feature = "handover-test")]
        let start = std::env::var_os("AGAVE_TEST_OFFER_REPAIR_START").map(PathBuf::from);
        thread::Builder::new()
            .name("offer-repair".into())
            .spawn(move || {
                let mut previous_gaps = Vec::new();
                loop {
                    thread::sleep(interval);
                    let Some(replica) = replica.upgrade() else {
                        break;
                    };
                    #[cfg(feature = "handover-test")]
                    if start.as_ref().is_some_and(|gate| !gate.exists()) {
                        continue;
                    }
                    let mut gaps = replica.missing_offer_parents();
                    if is_source {
                        // Give direct delivery and WAN repair time to fill new gaps.
                        // A locally retained offer can wait for original replay.
                        let offers = replica.offers.lock().unwrap();
                        gaps.retain(|parent| !offers.contains_key(parent));
                    }
                    for &parent in &gaps {
                        if (is_source && !previous_gaps.contains(&parent))
                            || replica.ready_offer(parent).is_some()
                        {
                            continue;
                        }
                        let retrieve = || -> Result<()> {
                            let mut socket =
                                TcpStream::connect_timeout(&peer, Duration::from_millis(500))?;
                            socket.set_read_timeout(Some(Duration::from_millis(500)))?;
                            socket.set_write_timeout(Some(Duration::from_millis(500)))?;
                            socket.write_all(&wincode::serialize(&parent)?)?;
                            let raw = read_frame_limit(&mut socket, MAX_SEAL)?;
                            if !raw.is_empty() {
                                receive_offer(&replica, parent, raw, event)?;
                            }
                            Ok(())
                        };
                        if let Err(error) = retrieve() {
                            log::trace!("checkpoint offer from {peer}: {error:#}");
                            break;
                        }
                    }
                    previous_gaps = gaps;
                }
            })?;
    }
    Ok(())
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
    let store = Mutex::new(live_ledger(ledger, secondary)?);
    serve(addr, move |s| {
        let mut request = [0; 16];
        s.read_exact(&mut request)?;
        let (after, head): (u64, u64) = wincode::deserialize_exact(&request)?;
        let result = {
            let mut store = store.lock().unwrap();
            store.catch_up_with_primary()?;
            scan_certificates(&store, after, head)?
        };
        write_frame(s, &wincode::serialize(&result)?)
    })
}

fn scan_certificates(
    store: &Blockstore,
    after: u64,
    head: u64,
) -> Result<(u64, Option<BlockFinalizationCert>)> {
    let after = after.max(head);
    let mut resume = after;
    let mut scanned = after;
    let mut unresolved = false;
    let root = store.max_root();
    for (slot, meta) in store.slot_meta_iterator(after.saturating_add(1))? {
        // A slot with no metadata yet can also arrive out of order. Slots
        // without metadata below the rooted frontier are already settled.
        if !unresolved && slot - 1 > scanned.max(root) {
            resume = scanned.max(root);
            unresolved = true;
        }
        scanned = slot;
        let dead = store.is_dead(slot);
        let full = meta.is_full();
        if !dead && !full && slot > root {
            unresolved = true;
        }
        if !unresolved {
            resume = slot;
        }
        if dead || !full {
            continue;
        }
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
                return Ok((slot, Some(cert.clone())));
            }
        }
    }
    Ok((resume, None))
}

#[cfg(test)]
fn certificate_carrier_shreds(
    signer: &solana_keypair::Keypair,
    slot: u64,
    bytes: &[u8],
) -> Vec<solana_ledger::shred::Shred> {
    use solana_ledger::shred::{Shred, Shredder};
    Shredder::new(slot, 0, 0, 0)
        .unwrap()
        .make_shreds_from_data_slice(
            signer,
            bytes,
            true,
            Default::default(),
            0,
            0,
            &mut Default::default(),
        )
        .unwrap()
        .into_iter()
        .filter(Shred::is_data)
        .collect()
}

#[cfg(test)]
#[test]
fn certificate_scan_crosses_aborted_carrier() {
    use solana_entry::block_component::BlockFooterV1;

    let dir = tempfile::tempdir().unwrap();
    let store = Blockstore::open(dir.path()).unwrap();
    let signer = solana_keypair::Keypair::new();
    let insert = |slot, bytes: &[u8]| {
        store
            .insert_shreds(certificate_carrier_shreds(&signer, slot, bytes), true)
            .unwrap();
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

#[cfg(test)]
#[test]
fn certificate_scan_revisits_late_carrier() -> Result<()> {
    use solana_entry::block_component::BlockFooterV1;

    let dir = tempfile::tempdir()?;
    let store = Blockstore::open(dir.path())?;
    let signer = solana_keypair::Keypair::new();
    let block = |cert| {
        wincode::serialize(&BlockComponent::BlockMarker(
            VersionedBlockMarker::from_block_footer(BlockFooterV1 {
                bank_hash: Default::default(),
                block_producer_time_nanos: 0,
                block_user_agent: vec![],
                block_final_cert: cert,
                skip_reward_cert: None,
                notar_reward_cert: None,
            }),
        ))
    };
    let cert = BlockFinalizationCert {
        slot: 1,
        ..BlockFinalizationCert::new_for_tests()
    };
    let mut early = certificate_carrier_shreds(&signer, 2, &block(Some(cert.clone()))?);
    let last = early.pop().unwrap();
    store.insert_shreds(early, true)?;
    assert!(!store.meta(2)?.unwrap().is_full());
    store.insert_shreds(certificate_carrier_shreds(&signer, 3, &block(None)?), true)?;

    let (resume, certificate) = scan_certificates(&store, 1, 0)?;
    assert_eq!((resume, certificate), (1, None));
    store.insert_shreds(vec![last], true)?;
    assert_eq!(scan_certificates(&store, resume, 0)?, (2, Some(cert)));

    // A skipped partial slot behind a newer root no longer holds the cursor.
    let mut skipped = certificate_carrier_shreds(&signer, 4, &block(None)?);
    skipped.pop().unwrap();
    store.insert_shreds(skipped, true)?;
    store.insert_shreds(certificate_carrier_shreds(&signer, 5, &block(None)?), true)?;
    assert_eq!(scan_certificates(&store, 3, 0)?, (3, None));
    store.set_roots([5].iter())?;
    assert_eq!(scan_certificates(&store, 3, 0)?, (5, None));
    Ok(())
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
fn publish_range(
    store: &Blockstore,
    dir: &Path,
    head: &mut Block,
    k: usize,
    compact: bool,
    cert: &BlockFinalizationCert,
    chain: &[Block],
) -> Result<()> {
    for (index, batch) in chain.chunks_exact(k).enumerate() {
        let next = batch[k - 1];
        let bytes = if compact {
            stream::Seal {
                parent: *head,
                last: next,
                count: k.try_into()?,
                certificate: cert.clone(),
            }
            .encode()?
        } else {
            wincode::serialize(&Batch {
                blocks: chain[index * k..]
                    .iter()
                    .map(|id| PrimaryBlock::read(store, id.slot))
                    .collect::<Result<_>>()?,
                count: k.try_into()?,
                certificate: cert.clone(),
            })?
        };
        let file = path(dir, *head);
        let tmp = file.with_extension("tmp");
        fs::write(&tmp, bytes)?;
        fs::rename(tmp, file)?;
        if compact {
            stream::trace("sealed", next);
        }
        *head = next;
    }
    Ok(())
}

pub fn publish(ledger: &Path, dir: &Path, head: Block, k: usize, compact: bool) -> Result<()> {
    publish_inner(ledger, dir, head, k, compact, None, None)
}

type OfferWake = (Mutex<u64>, Condvar);

pub fn publish_checkpoints(
    ledger: &Path,
    dir: &Path,
    head: Block,
    k: usize,
    events: Option<&Path>,
    peers: Vec<SocketAddr>,
) -> Result<()> {
    let wake = Arc::new(OfferWake::default());
    for peer in peers {
        push_inner(peer, dir.to_owned(), head, Some(wake.clone()));
    }
    publish_inner(ledger, dir, head, k, true, events, Some(&wake))
}

#[cfg(unix)]
pub(super) fn event_socket(path: &Path) -> std::io::Result<std::os::unix::net::UnixDatagram> {
    use std::{
        io::ErrorKind,
        os::unix::{fs::FileTypeExt, net::UnixDatagram},
    };

    // This path belongs to the source sidecar in the validator's private working directory.
    match UnixDatagram::bind(path) {
        Err(error)
            if error.kind() == ErrorKind::AddrInUse
                && fs::symlink_metadata(path)?.file_type().is_socket()
                && UnixDatagram::unbound()?
                    .connect(path)
                    .is_err_and(|err| err.kind() == ErrorKind::ConnectionRefused) =>
        {
            fs::remove_file(path)?;
            UnixDatagram::bind(path)
        }
        result => result,
    }
}

fn publish_inner(
    ledger: &Path,
    dir: &Path,
    mut head: Block,
    k: usize,
    compact: bool,
    events: Option<&Path>,
    wake: Option<&OfferWake>,
) -> Result<()> {
    ensure!(k > 0);
    fs::create_dir_all(dir)?;
    let mut store = live_ledger(ledger, dir.join("reader"))?;
    let mut scanned = head.slot;
    #[cfg(unix)]
    let events = events
        .map(|path| {
            let socket = event_socket(path)?;
            socket.set_read_timeout(Some(Duration::from_millis(25)))?;
            Ok::<_, std::io::Error>(socket)
        })
        .transpose()?;
    #[cfg(not(unix))]
    ensure!(
        events.is_none(),
        "checkpoint event publication requires Unix"
    );
    #[cfg(unix)]
    let mut pending: Option<BlockFinalizationCert> = None;
    #[cfg(unix)]
    let mut packet = vec![0; MAX_SEAL];
    loop {
        let previous = head;
        store.catch_up_with_primary()?;
        #[cfg(unix)]
        if let Some(cert) = &pending {
            if cert.slot <= head.slot {
                pending = None;
            } else if let Ok(chain) = blocks(&store, head, cert) {
                let previous = head;
                publish_range(&store, dir, &mut head, k, compact, cert, &chain)?;
                if head != previous {
                    stream::trace("sealed-event", head);
                }
                pending = None;
            }
        }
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
                    let chain = blocks(&store, head, cert)?;
                    publish_range(&store, dir, &mut head, k, compact, cert, &chain)?;
                }
            }
        }
        scanned = store.max_root();
        if head != previous
            && let Some((generation, updated)) = wake
        {
            *generation.lock().unwrap() += 1;
            updated.notify_all();
        }
        #[cfg(unix)]
        if let Some(socket) = &events {
            match socket.recv(&mut packet) {
                Ok(size) => {
                    if let Ok(cert) =
                        wincode::deserialize_exact::<BlockFinalizationCert>(&packet[..size])
                        && pending
                            .as_ref()
                            .is_none_or(|previous| cert.slot > previous.slot)
                    {
                        stream::trace(
                            "source-finality",
                            Block {
                                slot: cert.slot,
                                block_id: cert.block_id,
                            },
                        );
                        pending = Some(cert);
                    }
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(err) => return Err(err.into()),
            }
            continue;
        }
        thread::sleep(Duration::from_millis(100));
    }
}
pub fn push(peer: SocketAddr, dir: PathBuf, head: Block) {
    push_inner(peer, dir, head, None);
}

#[derive(Debug, PartialEq, Eq)]
enum OfferProgress {
    Advance(Block),
    Retry,
    Stop,
}

fn offer_progress(
    reply: impl Read,
    dir: &Path,
    head: Block,
    tip_slot: u64,
    tip: Option<Block>,
) -> Result<OfferProgress> {
    Ok(match read_offer_reply(reply)? {
        Ok(next) => {
            ensure!(
                next.slot == tip_slot && tip.is_none_or(|id| id == next),
                "unacknowledged checkpoint"
            );
            OfferProgress::Advance(next)
        }
        Err(DeclinedOffer::Superseded(resume))
            if resume.slot > head.slot && (tip == Some(resume) || path(dir, resume).is_file()) =>
        {
            // The receiver supplied its hard source head. Resume only from an
            // exact boundary in the local publication chain.
            OfferProgress::Advance(resume)
        }
        Err(DeclinedOffer::Closed) => OfferProgress::Stop,
        Err(DeclinedOffer::Busy | DeclinedOffer::Superseded(_)) => OfferProgress::Retry,
    })
}

fn push_inner(peer: SocketAddr, dir: PathBuf, mut head: Block, wake: Option<Arc<OfferWake>>) {
    thread::spawn(move || {
        loop {
            let before = wake.as_deref().map(|(value, _)| *value.lock().unwrap());
            let once = || -> Result<OfferProgress> {
                let raw = fs::read(path(&dir, head))?;
                let (last, slot) = if let Some(seal) = super::stream::Seal::decode(&raw)? {
                    (Some(seal.last), seal.last.slot)
                } else {
                    let batch: Batch = wincode::deserialize_exact(&raw)?;
                    (None, batch.blocks[usize::try_from(batch.count)? - 1].slot)
                };
                let mut s = connect(peer)?;
                s.write_all(&wincode::serialize(&head)?)?;
                write_frame(&mut s, &raw)?;
                offer_progress(s, &dir, head, slot, last)
            };
            match once() {
                Ok(OfferProgress::Advance(next)) => head = next,
                Ok(OfferProgress::Stop) => break,
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                        && wake.is_some() =>
                {
                    let (value, updated) = wake.as_deref().unwrap();
                    let _ = updated
                        .wait_timeout_while(
                            value.lock().unwrap(),
                            Duration::from_millis(100),
                            |value| Some(*value) == before,
                        )
                        .unwrap();
                }
                Ok(OfferProgress::Retry) | Err(_) => thread::sleep(Duration::from_millis(100)),
            }
        }
    });
}

fn control_peers(roster: &str) -> Result<Vec<SocketAddr>> {
    if roster.is_empty() {
        return Ok(Vec::new());
    }
    Ok(roster
        .split(',')
        .map(str::parse)
        .collect::<Result<_, _>>()?)
}

pub fn configured_replica() -> Option<std::sync::Arc<crate::validator::CheckpointFactory>> {
    use std::env;
    let genesis = PathBuf::from(env::var_os("AGAVE_CHECKPOINT_GENESIS")?);
    Some(Arc::new(move |store, native| {
        let dir = PathBuf::from(env::var("AGAVE_CHECKPOINT_DIR")?);
        let replay = super::PrimaryReplay::from_genesis(&genesis, &dir.join("replay"))?;
        let streamed = env::var_os("AGAVE_TURBINE_RECEIVE").is_some()
            || env::var_os("AGAVE_PAIR_LISTEN").is_some();
        let custody = streamed
            .then(|| stream::Custody::open(&dir, &replay))
            .transpose()?;
        let mut replica = super::Replica::new(1, store, dir.join("custody"), replay)?;
        replica.custody = custody.map(Arc::new);
        if let Ok(age) = env::var("AGAVE_CHECKPOINT_AGE_MS") {
            let age = Duration::from_millis(age.parse()?);
            let blocks = env::var("AGAVE_CHECKPOINT_MAX_BLOCKS")?.parse()?;
            ensure!(
                replica.custody.is_some() && !age.is_zero() && (1..=64).contains(&blocks),
                "adaptive cadence requires streaming, a positive age, and a batch of 1–64 blocks"
            );
            replica.cadence = Some(Cadence { blocks, age });
        }
        if let Ok(stall) = env::var("COLLISION_STALL_MS") {
            replica.control = Some(super::control::Voter::open(
                &dir.join("control"),
                env::var("COLLISION_VOTER")?.parse()?,
                Duration::from_millis(stall.parse()?),
            )?);
        }
        replica.restore(native.block_id().map(|block_id| Block {
            slot: native.slot(),
            block_id,
        }))?;
        let source_requests = if replica.custody.is_some() {
            let (source, requests) = super::replay::SourceReplay::new();
            let history = replica.history.lock().unwrap();
            if let Some(root) = history.root {
                let state = history.blocks[&root];
                source.prune(state.source, state.recovering);
            }
            drop(history);
            replica.source = Some(source);
            Some(requests)
        } else {
            None
        };
        let replica = Arc::new(replica);
        if let (Some(source), Some(requests)) = (&replica.source, source_requests) {
            source.start(&dir, &replica, requests)?;
        }
        if let Ok(listen) = env::var("AGAVE_OFFER_LISTEN") {
            let addresses = |value: &str| {
                value
                    .split(',')
                    .filter(|peer| !peer.is_empty())
                    .map(str::parse)
                    .collect::<Result<Vec<SocketAddr>, _>>()
            };
            let peers = addresses(&env::var("AGAVE_OFFER_PEERS")?)?;
            let sources = addresses(&env::var("AGAVE_OFFER_SOURCES").unwrap_or_default())?;
            repair_offers(&replica, listen.parse()?, peers, sources)?;
        }
        let inbox = replica.clone();
        #[cfg(feature = "handover-test")]
        let seal_limit = env::var_os("AGAVE_TEST_SEAL_LIMIT").map(PathBuf::from);
        serve(env::var("AGAVE_CHECKPOINT_LISTEN")?.parse()?, move |s| {
            let mut parent = [0; 40];
            s.read_exact(&mut parent)?;
            let parent: Block = wincode::deserialize_exact(&parent)?;
            let (tip, decision) = if inbox.custody.is_some() {
                let raw = read_frame_limit(s, MAX_SEAL)?;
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
                receive_offer(&inbox, parent, raw, "offered")?
            } else {
                let raw = read_frame(s)?;
                let head = inbox.offer_head(&inbox.history.lock().unwrap(), parent);
                if let Err(decision) = head {
                    return reply_to_offer(s, Block::default(), decision);
                }
                let checked = inbox
                    .replay
                    .lock()
                    .unwrap()
                    .verify(parent, wincode::deserialize_exact(&raw)?)?;
                let last = checked.blocks.last().context("empty checkpoint")?.0;
                (last, inbox.offer(parent, last, Arc::new(raw)))
            };
            reply_to_offer(s, tip, decision)
        })?;
        if replica.control.is_some() {
            let peers = control_peers(&env::var("AGAVE_CONTROL_PEERS")?)?;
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
                        receiver.recovery_bank_at(None)?;
                        let mut head = [0; 40];
                        s.read_exact(&mut head)?;
                        let wire = read_frame_limit(s, solana_message::v1::MAX_TRANSACTION_SIZE)?;
                        let result = receiver.submit_send(wincode::deserialize_exact(&head)?, wire);
                        if let Err(e) = result {
                            if e.downcast_ref::<std::io::Error>()
                                .is_some_and(|e| e.kind() == std::io::ErrorKind::WouldBlock)
                            {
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
            for peer in peers {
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

#[cfg(test)]
mod offer_tests {
    use {
        super::*,
        crate::checkpoint::{MAX_OFFERS_PER_PARENT, PrimaryReplay},
    };

    #[test]
    fn control_roster_allows_zero_remote_peers() -> Result<()> {
        assert!(control_peers("")?.is_empty());
        assert_eq!(
            control_peers("127.0.0.1:8000")?,
            ["127.0.0.1:8000".parse::<SocketAddr>()?]
        );
        assert!(control_peers("127.0.0.1:8000,").is_err());
        Ok(())
    }

    fn offer_replica(dir: &Path) -> Result<Replica> {
        let genesis = solana_ledger::genesis_utils::create_genesis_config(100_000_000);
        let genesis_path = dir.join("genesis");
        solana_ledger::blockstore::create_new_ledger(
            &genesis_path,
            &genesis.genesis_config,
            solana_genesis_utils::MAX_GENESIS_ARCHIVE_UNPACKED_SIZE,
            Default::default(),
        )?;
        let replay = PrimaryReplay::from_genesis(&genesis_path, &dir.join("replay"))?;
        let wan = Arc::new(Blockstore::open(&dir.join("wan"))?);
        Replica::new(1, wan, dir.join("custody"), replay)
    }

    #[test]
    fn full_offer_cache_keeps_the_sender_on_the_same_checkpoint() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let replica = offer_replica(dir.path())?;
        let parent = replica.replay.lock().unwrap().anchor();
        let tip = Block::new_unique(parent.slot + 1);
        for index in 0..MAX_OFFERS_PER_PARENT {
            assert_eq!(
                replica.offer(parent, tip, Arc::new(vec![index as u8])),
                OfferDecision::Retained
            );
        }
        let offer = Arc::new(vec![u8::MAX]);
        let decision = replica.offer(parent, tip, offer.clone());
        assert_eq!(decision, OfferDecision::Busy);
        let mut reply = Vec::new();
        reply_to_offer(&mut reply, tip, decision)?;
        assert_eq!(
            offer_progress(reply.as_slice(), dir.path(), parent, tip.slot, Some(tip))?,
            OfferProgress::Retry
        );

        assert_eq!(
            replica.offer(parent, tip, Arc::new(vec![0])),
            OfferDecision::Known
        );
        replica
            .offers
            .lock()
            .unwrap()
            .get_mut(&parent)
            .unwrap()
            .remove(0);
        let decision = replica.offer(parent, tip, offer.clone());
        assert_eq!(decision, OfferDecision::Retained);
        assert_eq!(replica.offer(parent, tip, offer), OfferDecision::Known);
        reply.clear();
        reply_to_offer(&mut reply, tip, decision)?;
        assert_eq!(reply, wincode::serialize(&tip)?);
        assert_eq!(
            offer_progress(reply.as_slice(), dir.path(), parent, tip.slot, Some(tip))?,
            OfferProgress::Advance(tip)
        );
        Ok(())
    }

    #[test]
    fn superseded_offer_resumes_only_at_a_known_publication_boundary() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let parent = Block::new_unique(1);
        let tip = Block::new_unique(2);
        let current = Block::new_unique(4);
        let mut reply = Vec::new();
        reply_to_offer(&mut reply, tip, OfferDecision::Superseded(current))?;
        assert_eq!(
            offer_progress(reply.as_slice(), dir.path(), parent, tip.slot, Some(tip))?,
            OfferProgress::Retry
        );
        fs::write(path(dir.path(), current), [])?;
        assert_eq!(
            offer_progress(reply.as_slice(), dir.path(), parent, tip.slot, Some(tip))?,
            OfferProgress::Advance(current)
        );
        Ok(())
    }

    #[test]
    fn superseded_seal_gets_resume_reply_before_certificate_verification() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let replica = offer_replica(dir.path())?;
        let old = replica.replay.lock().unwrap().anchor();
        let hard = Block::new_unique(old.slot + 2);
        let native = Block::new_unique(1);
        {
            let mut history = replica.history.lock().unwrap();
            history.root = Some(native);
            history.blocks.insert(
                native,
                super::super::Admitted {
                    parent: Block::default(),
                    source: hard,
                    head: hard,
                    recovering: false,
                },
            );
        }
        let seal = |parent: Block| stream::Seal {
            parent,
            last: Block::new_unique(parent.slot + 1),
            count: 1,
            certificate: BlockFinalizationCert {
                slot: parent.slot + 1,
                ..BlockFinalizationCert::new_for_tests()
            },
        };
        let stale = seal(old);
        assert_eq!(
            receive_offer(&replica, old, stale.encode()?, "offered")?,
            (stale.last, OfferDecision::Superseded(hard))
        );
        assert!(receive_offer(&replica, hard, seal(hard).encode()?, "offered").is_err());
        assert!(replica.offers.lock().unwrap().is_empty());
        Ok(())
    }
}
