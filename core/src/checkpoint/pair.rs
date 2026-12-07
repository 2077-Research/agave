//! Direct delivery of complete originals from paired LAN validators.
pub(super) mod quic;

use {
    super::{
        network,
        stream::{self, Original},
    },
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    crossbeam_channel::{Receiver, Sender, bounded, never, select_biased},
    solana_keypair::{Keypair, read_keypair_file},
    solana_ledger::{blockstore::Blockstore, blockstore_meta::BlockLocation},
    solana_pubkey::Pubkey,
    solana_runtime::bank_forks::SharableBanks,
    solana_turbine::block_stream::{SourceBudget, trace_egress},
    std::{
        collections::{BTreeMap, VecDeque},
        io::{Read, Write},
        net::{Shutdown, SocketAddr, TcpListener, TcpStream},
        path::{Path, PathBuf},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    },
    tokio::sync::Semaphore,
};

const PAIR_QUEUE: usize = 4;
const PAIR_WINDOW: usize = 4;
const TCP_CONNECTIONS: usize = 4;
const FRAME_HEADER: usize = 44;
// Keep room for two maximum-size frames, counting queued originals and
// everything written but still awaiting a durable receipt. The receiver
// applies the same byte budget across connections.
const PAIR_BYTES: usize = 2 * (network::MAX_FRAME + FRAME_HEADER);
const RECOVERY_SCAN: Duration = Duration::from_secs(1);
const POLL_SCAN: Duration = Duration::from_millis(15);
const RECENT_ROOTS: u64 = 64;

pub struct QuicPeer {
    address: SocketAddr,
    identity: Pubkey,
}

pub enum Peers {
    Tcp(Vec<SocketAddr>),
    Quic(Keypair, Vec<QuicPeer>),
}

impl Peers {
    pub fn configured() -> Result<Option<Self>> {
        let tcp = std::env::var("AGAVE_PAIR_PEERS").ok();
        let quic = std::env::var("AGAVE_PAIR_QUIC_PEERS").ok();
        ensure!(
            tcp.is_none() || quic.is_none(),
            "select one paired transport"
        );
        if let Some(roster) = quic {
            let peers = roster
                .split(',')
                .filter(|peer| !peer.is_empty())
                .map(|peer| {
                    let (identity, address) =
                        peer.split_once('@').context("expected pubkey@address")?;
                    Ok(QuicPeer {
                        address: address.parse()?,
                        identity: identity.parse()?,
                    })
                })
                .collect::<Result<_>>()?;
            Ok(Some(Self::Quic(identity_keypair()?, peers)))
        } else {
            tcp.map(|roster| {
                let peers = roster
                    .split(',')
                    .filter(|peer| !peer.is_empty())
                    .map(str::parse)
                    .collect::<std::result::Result<_, _>>()?;
                Ok(Self::Tcp(peers))
            })
            .transpose()
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Tcp(peers) => peers.is_empty(),
            Self::Quic(_, peers) => peers.is_empty(),
        }
    }
}

fn identity_keypair() -> Result<Keypair> {
    let path =
        std::env::var_os("AGAVE_PAIR_QUIC_KEYPAIR").context("missing paired QUIC identity")?;
    read_keypair_file(path).map_err(|error| anyhow::anyhow!("read paired QUIC identity: {error}"))
}

struct Originals {
    dir: PathBuf,
    banks: SharableBanks,
    version: u16,
    arrived: Sender<Block>,
    notify: Sender<()>,
}

impl Originals {
    fn retain(&self, id: Block, raw: &[u8]) -> Result<()> {
        let original: Original = wincode::deserialize_exact(raw)?;
        ensure!(
            original
                .data
                .authenticate(original.parent, &self.banks.root(), self.version)?
                .0
                == id,
            "wrong paired original"
        );
        if stream::retain(&self.dir, id, raw)? {
            stream::trace("received", id);
            stream::trace("paired", id);
            let _ = self.arrived.send(id);
            let _ = self.notify.try_send(());
        }
        Ok(())
    }
}

pub(super) fn receive(
    addr: SocketAddr,
    dir: PathBuf,
    banks: SharableBanks,
    version: u16,
    arrived: crossbeam_channel::Sender<Block>,
    notify: crossbeam_channel::Sender<()>,
) -> Result<Option<quic::Listener>> {
    let originals = Originals {
        dir,
        banks,
        version,
        arrived,
        notify,
    };
    if let Ok(source) = std::env::var("AGAVE_PAIR_QUIC_SOURCE") {
        return quic::listen(
            addr,
            &identity_keypair()?,
            source.parse()?,
            Arc::new(originals),
        )
        .map(Some);
    }
    listen_tcp(TcpListener::bind(addr)?, move |id, raw| {
        originals.retain(id, raw)
    })?;
    Ok(None)
}

fn listen_tcp(
    listener: TcpListener,
    retain: impl Fn(Block, &[u8]) -> Result<()> + Send + Sync + 'static,
) -> Result<()> {
    let connections = Arc::new(Semaphore::new(TCP_CONNECTIONS));
    let bytes = Arc::new(Semaphore::new(PAIR_BYTES));
    let retain = Arc::new(retain);
    network::serve_listener(listener, move |mut socket| {
        let permit = connections
            .clone()
            .try_acquire_owned()
            .context("paired TCP connection limit reached")?;
        let (bytes, retain) = (bytes.clone(), retain.clone());
        socket.set_nodelay(true)?;
        thread::Builder::new()
            .name("paired-tcp-rx".into())
            .spawn(move || {
                let _permit = permit;
                let result = (|| -> Result<()> {
                    loop {
                        let mut header = [0; FRAME_HEADER];
                        socket.read_exact(&mut header)?;
                        let id = wincode::deserialize_exact(&header[..40])?;
                        let size = u32::from_be_bytes(header[40..].try_into()?);
                        ensure!(
                            size as usize <= network::MAX_FRAME,
                            "oversized paired original"
                        );
                        let _bytes = bytes
                            .try_acquire_many(size + FRAME_HEADER as u32)
                            .context("paired TCP byte limit reached")?;
                        let raw = network::read_payload(&mut socket, size as usize)?;
                        retain(id, &raw)?;
                        socket.write_all(&[1])?;
                    }
                })();
                if let Err(error) = result {
                    log::debug!("paired TCP original: {error:#}");
                }
            })?;
        Ok(())
    })
}

struct Delivery {
    id: Block,
    raw: Arc<Vec<u8>>,
    bytes: Arc<AtomicUsize>,
}

impl Drop for Delivery {
    fn drop(&mut self) {
        self.bytes
            .fetch_sub(self.raw.len() + FRAME_HEADER, Ordering::Relaxed);
    }
}

struct Pair {
    queue: Queue,
    bytes: Arc<AtomicUsize>,
    enqueued: BTreeMap<u64, Block>,
}

enum Queue {
    Tcp(Sender<Delivery>),
    Quic(tokio::sync::mpsc::Sender<Delivery>),
}

impl Pair {
    fn start(peer: SocketAddr) -> Result<Self> {
        let (queue, incoming) = bounded(PAIR_QUEUE);
        let budget = SourceBudget::from_env()?;
        thread::Builder::new()
            .name("paired-egress".into())
            .spawn(move || {
                deliver(peer, incoming, budget);
            })?;
        Ok(Self {
            queue: Queue::Tcp(queue),
            bytes: Arc::default(),
            enqueued: BTreeMap::new(),
        })
    }

    fn start_quic(identity: &Keypair, peer: QuicPeer) -> Result<Self> {
        let (queue, incoming) = tokio::sync::mpsc::channel(PAIR_QUEUE);
        quic::start(identity, peer, incoming, SourceBudget::from_env()?)?;
        Ok(Self {
            queue: Queue::Quic(queue),
            bytes: Arc::default(),
            enqueued: BTreeMap::new(),
        })
    }

    fn enqueue(&mut self, id: Block, raw: &Arc<Vec<u8>>) -> bool {
        if self.enqueued.get(&id.slot) == Some(&id) {
            return false;
        }
        if self
            .bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let next = used + raw.len() + FRAME_HEADER;
                (next <= PAIR_BYTES).then_some(next)
            })
            .is_err()
        {
            stream::trace("pair-dropped", id);
            return false;
        }
        let delivery = Delivery {
            id,
            raw: raw.clone(),
            bytes: self.bytes.clone(),
        };
        let accepted = match &self.queue {
            Queue::Tcp(queue) => queue.try_send(delivery).is_ok(),
            Queue::Quic(queue) => queue.try_send(delivery).is_ok(),
        };
        if !accepted {
            stream::trace("pair-dropped", id);
            return false;
        }
        self.enqueued.insert(id.slot, id);
        true
    }
}

fn deliver(peer: SocketAddr, incoming: Receiver<Delivery>, mut budget: Option<SourceBudget>) {
    let mut pending = VecDeque::new();
    loop {
        if pending.is_empty() {
            let Ok(delivery) = incoming.recv() else {
                return;
            };
            pending.push_back(delivery);
        }
        let mut transfer = || -> Result<()> {
            let mut socket = network::connect(peer)?;
            socket.set_nodelay(true)?;
            send_window(&mut socket, &incoming, &mut pending, budget.as_mut())
        };
        match transfer() {
            Ok(()) => return,
            Err(error) => {
                // Keep every frame without a processed durable receipt. A
                // lost receipt can cause a duplicate on the new connection.
                log::debug!("retry paired originals to {peer}: {error:#}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

fn send_window(
    socket: &mut TcpStream,
    incoming: &Receiver<Delivery>,
    pending: &mut VecDeque<Delivery>,
    mut budget: Option<&mut SourceBudget>,
) -> Result<()> {
    let mut reader = socket.try_clone()?;
    let (expect_ack, written) = bounded(PAIR_WINDOW);
    let (notify_ack, acks) = bounded(PAIR_WINDOW);
    thread::scope(|scope| {
        scope.spawn(move || {
            for () in written {
                let mut receipt = [0];
                let received = reader.read_exact(&mut receipt).map(|_| receipt == [1]);
                let accepted = matches!(received, Ok(true));
                if notify_ack.send(received).is_err() || !accepted {
                    break;
                }
            }
        });
        let result = (|| -> Result<()> {
            let no_input = never();
            let mut input_open = true;
            let mut written = 0;
            loop {
                while written < pending.len() {
                    let delivery = &pending[written];
                    if let Some(budget) = &mut budget {
                        budget.limit(delivery.raw.len() + FRAME_HEADER)?;
                    }
                    socket.write_all(&wincode::serialize(&delivery.id)?)?;
                    network::write_frame(socket, &delivery.raw)?;
                    expect_ack
                        .send(())
                        .context("paired receipt reader stopped")?;
                    written += 1;
                }
                if !input_open && pending.is_empty() {
                    return Ok(());
                }
                let queue = if input_open && pending.len() < PAIR_WINDOW {
                    incoming
                } else {
                    &no_input
                };
                select_biased! {
                    recv(acks) -> result => {
                        ensure!(result.context("paired receipt reader stopped")??, "paired original was rejected");
                        // Receipts are FIFO on a single connection. Never
                        // carry a receipt to the next connection.
                        let delivery = pending.pop_front().context("unexpected paired receipt")?;
                        trace_egress("lan-paired", delivery.raw.len() + FRAME_HEADER, written + incoming.len());
                        stream::trace("pair-delivered", delivery.id);
                        written -= 1;
                    }
                    recv(queue) -> result => match result {
                        Ok(delivery) => pending.push_back(delivery),
                        Err(_) => input_open = false,
                    }
                }
            }
        })();
        let _ = socket.shutdown(Shutdown::Both);
        drop(expect_ack);
        drop(acks);
        result
    })
}

#[cfg(unix)]
pub(crate) fn notify_completed(
    store: &Blockstore,
    exit: Arc<std::sync::atomic::AtomicBool>,
    events: std::path::PathBuf,
) -> Result<()> {
    use std::os::unix::net::UnixDatagram;
    let socket = UnixDatagram::unbound()?;
    socket.set_nonblocking(true)?;
    let (send, completed) = bounded::<Vec<u64>>(64);
    thread::Builder::new()
        .name("pair-completed".into())
        .spawn(move || {
            while !exit.load(Ordering::Relaxed) {
                match completed.recv_timeout(Duration::from_millis(100)) {
                    Ok(slots) => {
                        for slot in slots {
                            let _ = socket.send_to(&slot.to_le_bytes(), &events);
                        }
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => (),
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
                }
            }
        })?;
    store.add_completed_slots_signal(send);
    Ok(())
}

fn publish_slot(store: &Blockstore, pairs: &mut [Pair], slot: u64, event: &str) -> Result<()> {
    if store.is_dead(slot) {
        return Ok(());
    }
    let Some(digest) = store.get_double_merkle_root(slot, BlockLocation::Original)? else {
        return Ok(());
    };
    let id = Block {
        slot,
        block_id: digest.into(),
    };
    if pairs
        .iter()
        .all(|peer| peer.enqueued.get(&slot) == Some(&id))
    {
        return Ok(());
    }
    let Ok(original) = Original::from_store(store, id) else {
        return Ok(());
    };
    let wire = Arc::new(wincode::serialize(&original)?);
    if wire.len() > network::MAX_FRAME {
        stream::trace("pair-dropped", id);
        return Ok(());
    }
    for pair in pairs {
        if pair.enqueue(id, &wire) {
            stream::trace(event, id);
        }
    }
    Ok(())
}

pub fn publish(ledger: &Path, secondary: &Path, peers: Peers, events: Option<&Path>) -> Result<()> {
    #[cfg(unix)]
    let events = events.map(network::event_socket).transpose()?;
    #[cfg(not(unix))]
    ensure!(events.is_none(), "paired slot notifications require Unix");
    let interval = if events.is_some() {
        RECOVERY_SCAN
    } else {
        POLL_SCAN
    };
    let mut store = network::live_ledger(ledger, secondary.to_path_buf())?;
    let mut pairs = match peers {
        Peers::Tcp(peers) => peers
            .into_iter()
            .map(Pair::start)
            .collect::<Result<Vec<_>>>()?,
        Peers::Quic(identity, peers) => peers
            .into_iter()
            .map(|peer| Pair::start_quic(&identity, peer))
            .collect::<Result<Vec<_>>>()?,
    };
    let mut next_scan = Instant::now();
    loop {
        if Instant::now() >= next_scan {
            store.catch_up_with_primary()?;
            // Include recently rooted data in case the sidecar started late,
            // its notification was lost, or a send queue was full.
            let floor = store.max_root().saturating_sub(RECENT_ROOTS).max(1);
            for pair in &mut pairs {
                pair.enqueued.retain(|slot, _| *slot >= floor);
            }
            for (slot, meta) in store.slot_meta_iterator(floor)? {
                if meta.is_full() {
                    publish_slot(&store, &mut pairs, slot, "pair-scan")?;
                }
            }
            next_scan = Instant::now() + interval;
        }
        let remaining = next_scan.saturating_duration_since(Instant::now());
        #[cfg(unix)]
        if let Some(socket) = &events {
            socket.set_read_timeout(Some(remaining.max(Duration::from_millis(1))))?;
            let mut packet = [0; 9];
            match socket.recv(&mut packet) {
                Ok(8) => {
                    let slot = u64::from_le_bytes(packet[..8].try_into()?);
                    store.catch_up_with_primary()?;
                    publish_slot(&store, &mut pairs, slot, "pair-event")?;
                }
                Ok(_) => (),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::Interrupted
                    ) =>
                {
                    ()
                }
                Err(error) => return Err(error.into()),
            }
            continue;
        }
        thread::sleep(remaining);
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::io::ErrorKind};

    fn accept(listener: &TcpListener) -> Result<TcpStream> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match listener.accept() {
                Ok((socket, _)) => {
                    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
                    return Ok(socket);
                }
                Err(error)
                    if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn received(socket: &mut TcpStream, raw: &[u8]) -> Result<Block> {
        let mut header = [0; 40];
        socket.read_exact(&mut header)?;
        assert_eq!(network::read_frame(socket)?, raw);
        Ok(wincode::deserialize_exact(&header)?)
    }

    fn wait_for_bytes(pair: &Pair, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while pair.bytes.load(Ordering::Relaxed) != expected {
            assert!(
                Instant::now() < deadline,
                "paired receipts did not release byte credits"
            );
            thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn paired_tcp_receives_from_two_connected_publishers() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let custody = dir.path().to_path_buf();
        listen_tcp(listener, move |id, raw| {
            stream::retain(&custody, id, raw)?;
            Ok(())
        })?;
        let mut first = network::connect(addr)?;
        let send = |socket: &mut TcpStream, id: Block, raw: &[u8]| -> Result<()> {
            socket.set_read_timeout(Some(Duration::from_secs(3)))?;
            socket.write_all(&wincode::serialize(&id)?)?;
            network::write_frame(socket, raw)?;
            let mut ack = [0];
            socket.read_exact(&mut ack)?;
            assert_eq!(ack, [1]);
            assert_eq!(
                std::fs::read(dir.path().join(format!("{}-{}", id.slot, id.block_id)))?,
                raw
            );
            Ok(())
        };
        send(&mut first, Block::new_unique(1), b"first")?;
        let mut second = network::connect(addr)?;
        send(&mut second, Block::new_unique(2), b"second")?;
        send(&mut first, Block::new_unique(3), b"first again")?;
        Ok(())
    }

    #[test]
    fn pairs_send_a_second_frame_before_the_first_receipt_and_retry_unacknowledged_frames()
    -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let mut pair = Pair::start(listener.local_addr()?)?;
        let first = Block::new_unique(1);
        let second = Block::new_unique(2);
        let raw = Arc::new(vec![3; 1024]);
        assert!(pair.enqueue(first, &raw));
        assert!(pair.enqueue(second, &raw));
        let mut socket = accept(&listener)?;
        assert_eq!(received(&mut socket, &raw)?, first);
        assert_eq!(received(&mut socket, &raw)?, second);
        assert_eq!(
            pair.bytes.load(Ordering::Relaxed),
            2 * (raw.len() + FRAME_HEADER)
        );
        socket.write_all(&[1])?;
        wait_for_bytes(&pair, raw.len() + FRAME_HEADER);
        drop(socket);

        let mut socket = accept(&listener)?;
        assert_eq!(received(&mut socket, &raw)?, second);
        socket.write_all(&[1])?;
        wait_for_bytes(&pair, 0);
        Ok(())
    }
}
