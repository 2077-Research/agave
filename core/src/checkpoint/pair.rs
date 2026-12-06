//! Direct delivery of complete originals from paired LAN validators.
use {
    super::{
        network,
        stream::{self, Original},
    },
    agave_votor_messages::consensus_message::Block,
    anyhow::{Result, ensure},
    solana_ledger::blockstore_meta::BlockLocation,
    solana_runtime::bank_forks::SharableBanks,
    solana_turbine::block_stream::{SourceBudget, trace_egress},
    std::{
        collections::BTreeMap,
        io::{Read, Write},
        net::{SocketAddr, TcpStream},
        path::Path,
        sync::Arc,
        thread,
        time::Duration,
    },
};

const PAIR_QUEUE: usize = 4;

pub(super) fn receive(
    addr: SocketAddr,
    dir: std::path::PathBuf,
    banks: SharableBanks,
    version: u16,
    arrived: crossbeam_channel::Sender<Block>,
    notify: crossbeam_channel::Sender<()>,
) -> Result<()> {
    network::serve(addr, move |socket| {
        loop {
            let mut header = [0; 40];
            socket.read_exact(&mut header)?;
            let id: Block = wincode::deserialize_exact(&header)?;
            let raw = network::read_frame(socket)?;
            let original: Original = wincode::deserialize_exact(&raw)?;
            ensure!(
                original
                    .data
                    .authenticate(original.parent, &banks.root(), version)?
                    .0
                    == id,
                "wrong paired original"
            );
            if stream::retain(&dir, id, &raw)? {
                stream::trace("received", id);
                stream::trace("paired", id);
                let _ = arrived.send(id);
                let _ = notify.try_send(());
            }
            socket.write_all(&[1])?;
        }
    })
}

fn send(socket: &mut Option<TcpStream>, peer: SocketAddr, id: Block, raw: &[u8]) -> Result<()> {
    if socket.is_none() {
        *socket = Some(network::connect(peer)?);
    }
    let socket = socket.as_mut().unwrap();
    socket.write_all(&wincode::serialize(&id)?)?;
    network::write_frame(socket, raw)?;
    let mut ack = [0];
    socket.read_exact(&mut ack)?;
    ensure!(ack == [1], "paired receiver did not retain the original");
    Ok(())
}

pub fn publish(ledger: &Path, secondary: &Path, peers: Vec<SocketAddr>) -> Result<()> {
    let mut store = network::live_ledger(ledger, secondary.to_path_buf())?;
    let mut senders = Vec::new();
    for peer in peers {
        let (send_queue, queue) = crossbeam_channel::bounded::<(Block, Arc<Vec<u8>>)>(PAIR_QUEUE);
        let mut budget = SourceBudget::from_env()?;
        thread::Builder::new()
            .name("paired-egress".into())
            .spawn(move || {
                let mut socket = None;
                while let Ok((id, raw)) = queue.recv() {
                    let depth = queue.len() + 1;
                    let deliver = || -> Result<()> {
                        if let Some(budget) = &mut budget {
                            budget.limit(raw.len() + 44)?;
                        }
                        send(&mut socket, peer, id, &raw)
                    };
                    let mut deliver = deliver;
                    match deliver() {
                        Ok(()) => {
                            trace_egress("lan-paired", raw.len() + 44, depth);
                            stream::trace("pair-delivered", id);
                        }
                        Err(error) => {
                            socket = None;
                            stream::trace("pair-dropped", id);
                            log::debug!("paired original to {peer}: {error:#}");
                        }
                    }
                }
            })?;
        senders.push(send_queue);
    }
    let mut root = store.max_root();
    let mut sent = BTreeMap::new();
    loop {
        store.catch_up_with_primary()?;
        // Reread the unrooted window so a later completion of an earlier slot,
        // or a switch to another original at the same slot, can be delivered.
        for (slot, meta) in store.slot_meta_iterator(root.saturating_add(1))? {
            if !meta.is_full() || store.is_dead(slot) {
                continue;
            }
            let Some(digest) = store.get_double_merkle_root(slot, BlockLocation::Original)? else {
                continue;
            };
            let id = Block {
                slot,
                block_id: digest.into(),
            };
            if sent.get(&slot) == Some(&id) {
                continue;
            }
            let Ok(original) = Original::from_store(&store, id) else {
                continue;
            };
            let wire = Arc::new(wincode::serialize(&original)?);
            for sender in &senders {
                if sender.try_send((id, wire.clone())).is_err() {
                    stream::trace("pair-dropped", id);
                }
            }
            sent.insert(slot, id);
        }
        root = store.max_root();
        sent.retain(|slot, _| *slot > root);
        thread::sleep(Duration::from_millis(15));
    }
}
