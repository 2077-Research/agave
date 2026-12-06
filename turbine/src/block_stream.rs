//! Secondary Turbine tree for original, leader-signed source shreds.
use crate::{
    broadcast_stage::BroadcastStage,
    cluster_nodes::{ClusterNodes, DATA_PLANE_FANOUT, stream_tree},
    retransmit_stage::RetransmitStage,
};
use crossbeam_channel::{Sender, bounded};
use solana_ledger::shred::Shred;
use solana_net_utils::SocketAddrSpace;
use solana_pubkey::Pubkey;
use std::{
    io,
    net::{SocketAddr, UdpSocket},
    path::Path,
    sync::OnceLock,
    thread,
};

type Member = (Pubkey, u64, SocketAddr);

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
        let (send, recv) = bounded::<Vec<Shred>>(32);
        thread::Builder::new()
            .name("source-turbine".into())
            .spawn(move || {
                while let Ok(batch) = recv.recv() {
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
                        {
                            let _ = socket.send_to(shred.payload().as_ref(), addr);
                        }
                    }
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
    pub fn relay(&self, leader: &Pubkey, shred: &Shred) -> io::Result<()> {
        let (_, addrs) = self
            .tree
            .get_retransmit_addrs(
                leader,
                &shred.id(),
                DATA_PLANE_FANOUT,
                &SocketAddrSpace::new(true),
            )
            .map_err(io::Error::other)?;
        for addr in addrs {
            self.socket.send_to(shred.payload().as_ref(), addr)?;
        }
        Ok(())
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
        use agave_worker_pool::{WorkerPool, WorkerPoolConfig};
        use solana_ledger::{
            blockstore_meta::BlockLocation,
            shred::filter::{ShredBatch, ShredRecoveryContext},
            sigverify_shreds::VerifiedShred,
        };
        use std::sync::Arc;
        let receiver = Arc::new(self);
        let sender = receiver.clone();
        let source_schedules = schedules.clone();
        let pool = WorkerPool::spawn(
            WorkerPoolConfig::new("sourceRecovery", std::num::NonZeroUsize::MIN),
            move |_| {
                let sender = sender.clone();
                let schedules = source_schedules.clone();
                move |batch: ShredBatch| {
                    for bytes in batch {
                        if let Ok(shred) = Shred::new_from_serialized_shred(bytes)
                            && let Some(key) =
                                schedules.slot_leader_at(shred.slot(), None).map(|v| v.id)
                            && shred.verify(&key)
                        {
                            let _ = sender.relay(&key, &shred);
                        }
                    }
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
                    let _ = receiver.relay(&leader, &shred);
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
