//! Native WAN checkpoint admission and custody for Agave.
pub mod control;
pub mod network;
pub mod pair;
#[cfg(feature = "handover-test")]
pub mod private_proof;
pub mod progress;
mod proof;
pub mod recovery;
mod replay;
pub use recovery::execute as execute_send;
pub mod stream;
pub use proof::{Batch, PrimaryBlock, PrimaryReplay, VerifiedBatch};
use {
    self::replay::Preparation,
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    indexmap::IndexMap,
    solana_entry::block_component::{BlockComponent, BlockMarkerV1, VersionedBlockMarker},
    solana_hash::Hash,
    solana_ledger::{
        blockstore::Blockstore,
        shred::{Shred, Shredder},
    },
    solana_runtime::checkpoint::{CheckpointPolicy, RECOVERY_TRANSACTION_TTL},
    solana_signature::Signature,
    std::{
        collections::{BTreeMap, BTreeSet},
        fmt,
        fs::{self, File},
        io::Write,
        path::PathBuf,
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    },
    wincode::{SchemaRead, SchemaWrite},
};

/// Batch bytes are serialized once by the relay and inserted unchanged into the proposal.
#[derive(SchemaRead, SchemaWrite)]
pub struct Record {
    pub parent: Block,
    pub batch: Option<Vec<u8>>,
}

pub struct AppliedRecord {
    pub record: Record,
    pub effect: Option<(u8, [u8; 40], Vec<u8>)>,
    raw: Vec<u8>,
}
pub fn read_record(wan: &Blockstore, block: Block) -> Result<AppliedRecord> {
    let (meta, shreds) = wan
        .get_complete_block_by_id(block.slot, block.block_id.to_hash())?
        .context("missing voted WAN block")?;
    let parent = Block {
        slot: meta.parent_slot.context("missing WAN parent")?,
        block_id: meta.parent_block_id.into(),
    };
    let active = shreds
        .get(meta.replay_fec_set_index as usize..)
        .context("invalid replay boundary")?;
    parse_record(parent, components(active)?)
}

pub fn components(shreds: &[Shred]) -> Result<Vec<BlockComponent>> {
    shreds
        .split_inclusive(|s| s.data_complete() || s.last_in_slot())
        .map(|chunk| {
            let raw = Shredder::deshred(chunk.iter().map(Shred::payload))
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok(wincode::deserialize(&raw)?)
        })
        .collect()
}

/// Decode the native checkpoint marker from already authenticated outer block components.
pub fn parse_record(parent: Block, components: Vec<BlockComponent>) -> Result<AppliedRecord> {
    let mut bytes = Vec::new();
    for component in components {
        match component {
            BlockComponent::BlockMarker(VersionedBlockMarker::V1(
                BlockMarkerV1::CheckpointChunk(chunk),
            )) => bytes.extend(chunk.into_inner()),
            BlockComponent::EntryBatch(entries) => ensure!(
                entries.iter().all(|e| e.transactions.is_empty()),
                "unexpected WAN transactions"
            ),
            _ => {}
        }
    }
    let record = AppliedRecord::decode(bytes)?;
    ensure!(parent == record.record.parent, "wrong WAN predecessor");
    Ok(record)
}

impl AppliedRecord {
    fn decode(bytes: Vec<u8>) -> Result<Self> {
        let config = wincode::config::Configuration::default()
            .with_preallocation_size_limit::<{ solana_entry::entry::MAX_DATA_SHREDS_SIZE }>();
        let (normal, effect) = control::split(&bytes)?;
        let effect = effect.map(|e| (e.kind, e.head, e.data.to_vec()));
        let record: Record = wincode::config::deserialize_exact(normal, config)?;
        Ok(AppliedRecord {
            record,
            effect,
            raw: bytes,
        })
    }
}

#[derive(Clone, Copy)]
struct Admitted {
    parent: Block,
    source: Block,
    head: Block,
    recovering: bool,
}

#[derive(Default)]
struct History {
    root: Option<Block>,
    pending_root: Option<Block>,
    blocks: BTreeMap<Block, Admitted>,
    extended: BTreeSet<Block>,
    proposals: BTreeMap<Block, recovery::Proposal>,
    checkpoint_batches: BTreeMap<Block, CheckpointBatch>,
}

// The offer cache is speculative. Native admission separately retains the
// record and originals of each candidate it can vote to protect.
const MAX_OFFER_PARENTS: usize = 256;
const MAX_OFFERS_PER_PARENT: usize = 8;

#[derive(Debug, PartialEq, Eq)]
enum OfferDecision {
    Retained,
    Known,
    Busy,
    Superseded(Block),
    Closed,
}

#[derive(Clone)]
struct Offer {
    last: Block,
    bytes: Arc<Vec<u8>>,
    received: Instant,
}

struct Cadence {
    blocks: u32,
    age: Duration,
}

struct CheckpointBatch {
    bytes: Arc<Vec<u8>>,
    count: u32,
}

enum Checkpoint {
    Waiting,
    Holding(Duration),
    Ready(Arc<Vec<u8>>),
}

struct QueuedSend {
    wire: Arc<Vec<u8>>,
    received: Instant,
    rejected_at: Option<Hash>,
}

impl QueuedSend {
    fn expired(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.received) >= RECOVERY_TRANSACTION_TTL
    }
}

fn make_send_room(pool: &mut IndexMap<Signature, QueuedSend>, head: Hash, capacity: usize) -> bool {
    let now = Instant::now();
    pool.retain(|_, send| !send.expired(now));
    if pool.len() >= capacity {
        let rejected = pool
            .iter()
            .find_map(|(sig, send)| (send.rejected_at == Some(head)).then_some(*sig));
        if let Some(sig) = rejected {
            pool.shift_remove(&sig);
        }
    }
    pool.len() < capacity
}

pub struct Replica {
    start: u64,
    wan: Arc<Blockstore>,
    dir: PathBuf,
    replay: Mutex<Arc<PrimaryReplay>>,
    pub control: Option<control::Voter>,
    custody: Option<Arc<stream::Custody>>,
    source: Option<replay::SourceReplay>,
    history: Mutex<History>,
    banks: Mutex<BTreeMap<Block, recovery::ApplicationBank>>,
    pending: Mutex<BTreeMap<Block, (Block, Vec<u8>)>>,
    sends: Mutex<IndexMap<Signature, QueuedSend>>,
    offers: Mutex<BTreeMap<Block, Vec<Offer>>>,
    cadence: Option<Cadence>,
    proposal_update: crossbeam_channel::Sender<()>,
    proposal_updates: crossbeam_channel::Receiver<()>,
}
impl fmt::Debug for Replica {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Replica")
            .field("start", &self.start)
            .finish_non_exhaustive()
    }
}
impl Replica {
    pub fn new(
        start: u64,
        wan: Arc<Blockstore>,
        dir: PathBuf,
        replay: PrimaryReplay,
    ) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let (proposal_update, proposal_updates) = crossbeam_channel::bounded(1);
        Ok(Self {
            start,
            wan,
            dir,
            banks: Mutex::new([(replay.anchor, replay.source_bank(replay.bank()))].into()),
            control: None,
            custody: None,
            source: None,
            pending: Mutex::default(),
            sends: Mutex::default(),
            replay: Mutex::new(Arc::new(replay)),
            history: Mutex::default(),
            offers: Mutex::default(),
            cadence: None,
            proposal_update,
            proposal_updates,
        })
    }
    pub fn submit_send(&self, parent: Block, wire: Vec<u8>) -> Result<()> {
        self.queue_recovery_transaction(Some(parent), wire)?;
        Ok(())
    }

    fn recovery_bank_at(&self, parent: Option<Block>) -> Result<(u64, recovery::ApplicationBank)> {
        let history = self.history.lock().unwrap();
        let native = history
            .root
            .filter(|root| history.blocks[root].recovering)
            .context("WAN recovery is inactive")?;
        let bank = self
            .banks
            .lock()
            .unwrap()
            .get(&parent.unwrap_or(history.blocks[&native].head))
            .cloned()
            .context("unknown application parent")?;
        Ok((native.slot, bank))
    }

    fn queue_recovery_transaction(
        &self,
        parent: Option<Block>,
        wire: Vec<u8>,
    ) -> Result<Signature> {
        let (_, bank) = self.recovery_bank_at(parent)?;
        let sig =
            recovery::check_input(&bank, &wire, TransactionVerificationMode::FullVerification)?;
        let mut pool = self.sends.lock().unwrap();
        let now = Instant::now();
        if let Some(send) = pool.get(&sig) {
            if !send.expired(now) {
                return Ok(sig);
            }
            pool.shift_remove(&sig);
        }
        let capacity = crate::banking_stage::TOTAL_BUFFERED_PACKETS;
        if pool.len() >= capacity && !make_send_room(&mut pool, bank.last_blockhash(), capacity) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "recovery transaction buffer is full",
            )
            .into());
        }
        pool.insert(
            sig,
            QueuedSend {
                wire: Arc::new(wire),
                received: now,
                rejected_at: None,
            },
        );
        Ok(sig)
    }
    fn offer_head(&self, history: &History, parent: Block) -> Result<Block, OfferDecision> {
        let hard = if let Some(root) = history.root {
            let state = history.blocks[&root];
            if state.recovering {
                return Err(OfferDecision::Closed);
            }
            state.head
        } else {
            self.replay.lock().unwrap().anchor()
        };
        if parent.slot < hard.slot || (parent.slot == hard.slot && parent != hard) {
            return Err(OfferDecision::Superseded(hard));
        }
        Ok(hard)
    }

    fn offer(&self, parent: Block, last: Block, bytes: Arc<Vec<u8>>) -> OfferDecision {
        let history = self.history.lock().unwrap();
        let hard = match self.offer_head(&history, parent) {
            Ok(hard) => hard,
            Err(decision) => return decision,
        };
        let mut offers = self.offers.lock().unwrap();
        // Future offers cannot use the space reserved for the current hard head.
        let capacity = MAX_OFFER_PARENTS - usize::from(parent != hard);
        if !offers.contains_key(&parent) && offers.len() >= capacity {
            return OfferDecision::Busy;
        }
        let candidates = offers.entry(parent).or_default();
        if candidates.iter().any(|offer| offer.bytes == bytes) {
            return OfferDecision::Known;
        }
        if candidates.len() == MAX_OFFERS_PER_PARENT {
            if let Some(source) = &self.source {
                candidates.retain(|offer| !source.forget_invalid(parent, &offer.bytes));
            }
            if candidates.len() == MAX_OFFERS_PER_PARENT {
                return OfferDecision::Busy;
            }
        }
        if let Some(source) = &self.source {
            let _ = source.request(parent, &bytes, None);
        }
        let index = candidates.partition_point(|offer| offer.last >= last);
        candidates.insert(
            index,
            Offer {
                last,
                bytes,
                received: Instant::now(),
            },
        );
        if self.source.is_none() {
            let _ = self.proposal_update.try_send(());
        }
        OfferDecision::Retained
    }

    fn ready_offer(&self, parent: Block) -> Option<Offer> {
        self.offers
            .lock()
            .unwrap()
            .get(&parent)?
            .iter()
            .find_map(|offer| {
                self.source
                    .as_ref()
                    .is_none_or(|source| source.ready(parent, &offer.bytes))
                    .then(|| offer.clone())
            })
    }

    fn checkpoint(
        &self,
        parent: Block,
        batches: &mut BTreeMap<Block, CheckpointBatch>,
    ) -> Checkpoint {
        let Some(cadence) = &self.cadence else {
            return self
                .ready_offer(parent)
                .map_or(Checkpoint::Waiting, |offer| Checkpoint::Ready(offer.bytes));
        };
        let Some(source) = &self.source else {
            return Checkpoint::Waiting;
        };
        // Keep the exact range stable from its release through proposal, even
        // if more one-block offers finish replay while this range is pending.
        let limit = if let Some(batch) = batches.get(&parent) {
            match source.prepare(parent, &batch.bytes) {
                Preparation::Ready(..) => return Checkpoint::Ready(batch.bytes.clone()),
                Preparation::Pending(_) => return Checkpoint::Waiting,
                Preparation::Invalid => {
                    let shorter = batch.count - 1;
                    batches.remove(&parent);
                    shorter
                }
            }
        } else {
            cadence.blocks
        };
        let Some(first) = self.ready_offer(parent) else {
            return Checkpoint::Waiting;
        };
        if limit == 0 {
            return Checkpoint::Waiting;
        }
        let remaining = cadence.age.saturating_sub(first.received.elapsed());
        let mut range = vec![first];
        while range.len() < limit as usize {
            let Some(next) = self.ready_offer(range.last().unwrap().last) else {
                break;
            };
            range.push(next);
        }
        if limit == cadence.blocks && range.len() < limit as usize && !remaining.is_zero() {
            return Checkpoint::Holding(remaining);
        }
        for (index, last) in range.into_iter().enumerate().rev() {
            let count = index as u32 + 1;
            let bytes = if count == 1 {
                last.bytes
            } else {
                let Ok(Some(mut seal)) = stream::Seal::decode(&last.bytes) else {
                    continue;
                };
                seal.parent = parent;
                seal.count = count;
                let Ok(wire) = seal.encode() else {
                    continue;
                };
                Arc::new(wire)
            };
            let status = source.prepare(parent, &bytes);
            if matches!(status, Preparation::Invalid) {
                continue;
            }
            batches.insert(
                parent,
                CheckpointBatch {
                    count,
                    bytes: bytes.clone(),
                },
            );
            return if matches!(status, Preparation::Ready(..)) {
                Checkpoint::Ready(bytes)
            } else {
                Checkpoint::Waiting
            };
        }
        Checkpoint::Waiting
    }

    fn missing_offer_parents(&self) -> Vec<Block> {
        let history = self.history.lock().unwrap();
        let root = history.root.map(|root| history.blocks[&root]);
        if root.is_some_and(|state| state.recovering) {
            return Vec::new();
        }
        let first = root.map_or_else(|| self.replay.lock().unwrap().anchor(), |state| state.head);
        let mut parents = vec![first];
        for state in history.blocks.values().rev().take(8) {
            if !state.recovering && !parents.contains(&state.head) {
                parents.push(state.head);
            }
        }
        drop(history);

        // Adaptive batches follow ready one-block offers beyond the native
        // history. Repair the first gap on each chain, up to one batch.
        let limit = self.cadence.as_ref().map_or(1, |cadence| cadence.blocks);
        let mut missing = Vec::new();
        for mut parent in parents {
            for _ in 0..limit {
                let Some(offer) = self.ready_offer(parent) else {
                    if !missing.contains(&parent) {
                        missing.push(parent);
                    }
                    break;
                };
                parent = offer.last;
            }
        }
        missing
    }
    fn admit(&self, block: Block) -> Result<()> {
        let mut history = self.history.lock().unwrap();
        if !history.blocks.contains_key(&block) {
            self.admit_locked(block, &mut history)?;
            let _ = self.proposal_update.try_send(());
        }
        Ok(())
    }

    fn admit_locked(&self, block: Block, history: &mut History) -> Result<()> {
        let heads = &mut history.blocks;
        if heads.contains_key(&block) {
            return Ok(());
        }
        let mut pending = Vec::new();
        let mut next = block;
        while next.slot >= self.start && !heads.contains_key(&next) {
            ensure!(
                history.root.is_none_or(|root| next.slot > root.slot),
                "WAN block outside finalized ancestry"
            );
            let record = read_record(&self.wan, next)?;
            ensure!(
                record.record.parent.slot < next.slot,
                "invalid WAN ancestry"
            );
            let parent = record.record.parent;
            pending.push((next, record));
            next = parent;
        }
        ensure!(
            history.root.is_none() || heads.contains_key(&next),
            "WAN ancestry misses finalized root"
        );
        let replay = self.replay.lock().unwrap();
        let (mut head, mut recovering) = heads
            .get(&next)
            .map(|s| (s.head, s.recovering))
            .unwrap_or((replay.anchor, false));
        let mut source = heads.get(&next).map_or(replay.anchor, |s| s.source);
        for (id, record) in pending.into_iter().rev() {
            if let Some((kind, boundary, data)) = &record.effect {
                ensure!(
                    record.record.batch.is_none() && *boundary == key(head),
                    "stale recovery record"
                );
                let voter = self.control.as_ref().context("unregistered recovery")?;
                if *kind == control::ENTER {
                    ensure!(!recovering, "second takeover");
                    voter.committee.verify(boundary, data)?;
                    recovering = true;
                } else {
                    ensure!(recovering, "unauthorized successor");
                    let child = successor(head, id)?;
                    let bank = if history
                        .proposals
                        .get(&head)
                        .is_some_and(|p| p.wire == *data)
                    {
                        history.proposals.remove(&head).unwrap().bank
                    } else {
                        let parent =
                            self.fork_parent(&replay, &mut history.extended, source, head)?;
                        recovery::execute(parent, child.slot, data)?
                    };
                    self.banks.lock().unwrap().insert(child, bank);
                    self.pending
                        .lock()
                        .unwrap()
                        .insert(child, (head, data.clone()));
                    head = child;
                }
            } else if let Some(bytes) = &record.record.batch {
                ensure!(!recovering, "old primary checkpoint after takeover");
                if let Some(source) = &self.source {
                    let (last, bank) = source.request(head, bytes, Some(id))?;
                    head = last;
                    if let Some(bank) = bank {
                        self.banks.lock().unwrap().insert(head, bank);
                    }
                    stream::trace_pair("admitted", id, last);
                } else if let Some(custody) = &self.custody {
                    let seal =
                        stream::Seal::decode(bytes)?.context("expected compact WAN checkpoint")?;
                    let last = seal.last;
                    let verified = seal.verify(head, &replay, |source| {
                        custody
                            .read(source)
                            .inspect_err(|_| stream::trace_pair("blocked", id, source))
                    })?;
                    custody.sync()?;
                    head = replay.apply_verified(head, verified)?;
                    stream::trace_pair("admitted", id, last);
                } else {
                    head = replay.apply(head, wincode::deserialize_exact(bytes)?)?;
                }
                if self.control.is_some() && self.source.is_none() {
                    let mut banks = self.banks.lock().unwrap();
                    if let std::collections::btree_map::Entry::Vacant(entry) = banks.entry(head) {
                        entry.insert(replay.restore(head)?);
                    }
                }
            }
            let tmp = self.dir.join("pending");
            let mut file = File::create(&tmp)?;
            file.write_all(&record.raw)?;
            file.sync_all()?;
            fs::rename(tmp, self.dir.join(format!("{}-{}", id.slot, id.block_id)))?;
            File::open(&self.dir)?.sync_all()?;
            stream::trace_pair("retained", id, record.record.parent);
            if !recovering {
                source = head;
            }
            heads.insert(
                id,
                Admitted {
                    parent: record.record.parent,
                    source,
                    head,
                    recovering,
                },
            );
        }
        Ok(())
    }

    fn fork_parent(
        &self,
        replay: &PrimaryReplay,
        extended: &mut BTreeSet<Block>,
        source: Block,
        head: Block,
    ) -> Result<recovery::ApplicationBank> {
        if head == source || !extended.insert(head) {
            self.rebuild_bank(replay, source, head)
        } else {
            self.banks
                .lock()
                .unwrap()
                .get(&head)
                .cloned()
                .context("missing admitted application bank")
        }
    }

    fn propose_recovery(
        &self,
        history: &mut History,
        state: Admitted,
        record: &[u8],
    ) -> Result<Vec<u8>> {
        if !history.proposals.contains_key(&state.head) {
            let inputs: Vec<_> = {
                let mut pool = self.sends.lock().unwrap();
                let now = Instant::now();
                pool.retain(|_, send| !send.expired(now));
                pool.iter()
                    .map(|(sig, send)| (*sig, send.wire.clone()))
                    .collect()
            };
            if inputs.is_empty() {
                return Ok(record.to_vec());
            }
            let parent = self.fork_parent(
                &self.replay.lock().unwrap(),
                &mut history.extended,
                state.source,
                state.head,
            )?;
            let blockhash = parent.last_blockhash();
            match recovery::build(parent, inputs.iter().map(|(_, wire)| wire.as_slice()))? {
                recovery::Build::Ready(proposal) => {
                    history.proposals.insert(state.head, proposal);
                }
                recovery::Build::Empty(rejected) => {
                    // These attempts ran without a preceding transaction changing the
                    // recovery bank. Reclaim their space under pressure at this hard
                    // head and allow retries if the application state advances.
                    if history
                        .root
                        .is_some_and(|root| history.blocks[&root].head == state.head)
                    {
                        let mut pool = self.sends.lock().unwrap();
                        for index in rejected {
                            let (sig, wire) = &inputs[index];
                            if let Some(send) = pool.get_mut(sig)
                                && Arc::ptr_eq(&send.wire, wire)
                            {
                                send.rejected_at = Some(blockhash);
                            }
                        }
                    }
                    return Ok(record.to_vec());
                }
            }
        }
        Ok(control::wrap(
            record,
            control::SUCCESSOR,
            &key(state.head),
            &history.proposals[&state.head].wire,
        ))
    }

    fn rebuild_bank(
        &self,
        replay: &PrimaryReplay,
        source: Block,
        mut head: Block,
    ) -> Result<recovery::ApplicationBank> {
        let mut path = Vec::new();
        let pending = self.pending.lock().unwrap();
        while head != source {
            ensure!(
                head.slot > source.slot,
                "application branch misses recovery source"
            );
            let (parent, bytes) = match pending.get(&head) {
                Some(record) => record.clone(),
                None => progress::Progress::read_send(&self.dir, head)?,
            };
            path.push((head.slot, bytes));
            head = parent;
        }
        drop(pending);
        let mut bank = replay.independent_bank(source)?;
        for (slot, bytes) in path.into_iter().rev() {
            bank = execute_send(bank, slot, &bytes)?;
            bank.root();
        }
        Ok(bank)
    }

    fn restore(&self, native_root: Option<Block>) -> Result<()> {
        if let Some(mut saved) = progress::Progress::load(&self.dir)? {
            if let Some(root) = native_root
                && root.slot == saved.native.slot
            {
                ensure!(
                    root == saved.native,
                    "saved root conflicts with native root"
                );
            }
            if let Some(custody) = &self.custody {
                let replay = self.replay.lock().unwrap();
                ensure!(
                    saved.source_anchor == replay.anchor(),
                    "different registered source genesis"
                );
                replay::restore_source(&replay, custody, saved.source)?;
            }
            let bank = saved.restore(
                &self.dir,
                &self.replay.lock().unwrap(),
                self.control.as_ref().map(|voter| &voter.committee),
                |id| {
                    AppliedRecord::decode(fs::read(
                        self.dir.join(format!("{}-{}", id.slot, id.block_id)),
                    )?)
                },
            )?;
            let mut history = self.history.lock().unwrap();
            history.root = Some(saved.native);
            history.blocks.insert(
                saved.native,
                Admitted {
                    parent: saved.native,
                    source: saved.source,
                    head: saved.application,
                    recovering: saved.recovering,
                },
            );
            let mut banks = self.banks.lock().unwrap();
            banks.clear();
            banks.insert(saved.application, bank);
        }
        let mut history = self.history.lock().unwrap();
        if let Some(root) = native_root
            && root.slot >= self.start
        {
            self.apply_finalized(root, &mut history)
        } else {
            self.observe_root(&history)
        }
    }

    fn observe_root(&self, history: &History) -> Result<()> {
        if let (Some(voter), Some(root)) = (&self.control, history.root) {
            let state = history.blocks[&root];
            voter.committed(root.slot, key(state.head), state.recovering)?;
        }
        Ok(())
    }

    fn apply_pending_finalized(&self, history: &mut History) {
        if let Some(block) = history.pending_root {
            if let Err(error) = self.apply_finalized(block, history) {
                error!("cannot apply finalized recovery state at {block:?}: {error:#}");
            } else {
                history.pending_root = None;
                let _ = self.proposal_update.try_send(());
            }
        }
    }

    fn apply_finalized(&self, block: Block, history: &mut History) -> Result<()> {
        if history.root.is_some_and(|root| block.slot < root.slot) {
            return self.observe_root(history);
        }
        let mut cursor = block;
        let mut path = Vec::new();
        while cursor.slot >= self.start && Some(cursor) != history.root {
            ensure!(
                history.root.is_none_or(|root| cursor.slot > root.slot),
                "conflicting finalized WAN root"
            );
            let parent = match history.blocks.get(&cursor) {
                Some(state) => state.parent,
                None => read_record(&self.wan, cursor)?.record.parent,
            };
            ensure!(parent.slot < cursor.slot, "invalid finalized WAN ancestry");
            path.push(cursor);
            cursor = parent;
        }
        ensure!(
            history.root.is_none_or(|root| root == cursor),
            "WAN ancestry misses finalized root"
        );
        if path.is_empty() {
            return self.observe_root(history);
        }
        for id in path.into_iter().rev() {
            self.admit_locked(id, history)?;
            let state = history.blocks[&id];
            let checkpoint = !state.recovering
                && history
                    .root
                    .is_none_or(|root| history.blocks[&root].head != state.head);
            if let Some((parent, wire)) = self.pending.lock().unwrap().get(&state.head) {
                let bank = self
                    .banks
                    .lock()
                    .unwrap()
                    .get(&state.head)
                    .cloned()
                    .context("missing admitted bank")?;
                bank.root();
                let now = Instant::now();
                self.sends.lock().unwrap().retain(|_, send| {
                    !send.expired(now)
                        && recovery::check_input(
                            &bank,
                            &send.wire,
                            TransactionVerificationMode::HashOnly,
                        )
                        .is_ok()
                });
                progress::Progress::retain_send(&self.dir, state.head, *parent, wire)?;
            }
            let mut saved =
                progress::Progress::new(Block::default(), self.replay.lock().unwrap().anchor());
            saved.native = id;
            saved.source = state.source;
            saved.application = state.head;
            if state.recovering {
                let voter = self.control.as_ref().context("unregistered recovery")?;
                saved.enter_recovery(&voter.committee);
            }
            saved.save(&self.dir)?;
            history.root = Some(id);
            self.prune(id, history);
            if checkpoint {
                stream::trace_pair("checkpoint-applied", state.head, id);
            }
            // A later finalized carrier may still be waiting for source replay.
            // Start observing each durable hard head as it is applied.
            self.observe_root(history)?;
        }
        Ok(())
    }
    fn prune(&self, root: Block, history: &mut History) {
        let state = history.blocks[&root];
        // Block sorts by slot first, so each reachable parent precedes its children.
        let mut reachable = BTreeSet::new();
        let mut applications = BTreeSet::new();
        history.blocks.retain(|id, entry| {
            if *id != root && !reachable.contains(&entry.parent) {
                return false;
            }
            reachable.insert(*id);
            applications.insert(entry.head);
            true
        });
        history.extended.retain(|id| applications.contains(id));
        self.pending
            .lock()
            .unwrap()
            .retain(|id, _| *id != state.head && applications.contains(id));
        self.banks
            .lock()
            .unwrap()
            .retain(|id, _| applications.contains(id));
        history.proposals.retain(|id, _| applications.contains(id));
        if let Some(source) = &self.source {
            source.prune(state.source, state.recovering);
        }
        self.offers.lock().unwrap().retain(|parent, _| {
            !state.recovering && (parent.slot > state.head.slot || *parent == state.head)
        });
        history.checkpoint_batches.retain(|parent, _| {
            !state.recovering && (parent.slot > state.head.slot || *parent == state.head)
        });
    }
}
impl CheckpointPolicy for Replica {
    fn recovery_bank(&self) -> Option<(u64, Arc<solana_runtime::bank::Bank>)> {
        self.recovery_bank_at(None)
            .ok()
            .map(|(slot, bank)| (slot, bank.bank()))
    }

    fn submit_recovery_transaction(
        &self,
        wire: Vec<u8>,
    ) -> std::io::Result<solana_signature::Signature> {
        self.queue_recovery_transaction(None, wire)
            .map_err(std::io::Error::other)
    }

    fn checkpoint_delay(&self, parent: Block) -> Option<Duration> {
        let mut history = self.history.lock().unwrap();
        let head = if parent.slot < self.start {
            self.replay.lock().unwrap().anchor()
        } else {
            let state = history.blocks.get(&parent)?;
            if state.recovering {
                return None;
            }
            state.head
        };
        match self.checkpoint(head, &mut history.checkpoint_batches) {
            Checkpoint::Waiting => None,
            Checkpoint::Holding(delay) => Some(delay),
            Checkpoint::Ready(_) => Some(Duration::ZERO),
        }
    }
    fn proposal_updates(&self) -> crossbeam_channel::Receiver<()> {
        self.proposal_updates.clone()
    }
    fn admission_updates(&self) -> crossbeam_channel::Receiver<()> {
        self.custody
            .as_ref()
            .map_or_else(crossbeam_channel::never, |c| c.updates.clone())
    }
    fn activation_slot(&self) -> u64 {
        self.start
    }
    fn propose(&self, parent: Block) -> Vec<u8> {
        let neutral = || {
            wincode::serialize(&Record {
                parent,
                batch: None,
            })
            .expect("serializable empty checkpoint")
        };
        let mut history = self.history.lock().unwrap();
        let (head, recovering) = if parent.slot >= self.start {
            if let Err(error) = self.admit_locked(parent, &mut history) {
                debug!("cannot extend checkpoint state at {parent:?}: {error:#}");
                // Voters still admit the parent before inheriting its state.
                return neutral();
            }
            let state = history.blocks[&parent];
            (state.head, state.recovering)
        } else {
            (self.replay.lock().unwrap().anchor, false)
        };
        if let Some(v) = &self.control {
            let normal = neutral();
            if recovering {
                let state = history.blocks[&parent];
                return self
                    .propose_recovery(&mut history, state, &normal)
                    .unwrap_or_else(|error| {
                        error!("cannot build recovery proposal: {error:#}");
                        normal
                    });
            }
            if let Some(cert) = v.certificate(&key(head)) {
                return control::wrap(&normal, control::ENTER, &key(head), &cert);
            }
        }
        let offer = match self.checkpoint(head, &mut history.checkpoint_batches) {
            Checkpoint::Ready(bytes) => Some(bytes),
            _ => None,
        };
        if stream::trace_enabled()
            && let Some(wire) = &offer
            && let Ok(Some(seal)) = stream::Seal::decode(wire)
        {
            stream::trace_pair("checkpoint-proposed", seal.last, parent);
            eprintln!(
                "CHECKPOINT_SIZE {} {} {}",
                seal.last.slot, seal.last.block_id, seal.count
            );
        }
        wincode::serialize(&(parent, offer.as_ref().map(|bytes| bytes.as_slice())))
            .expect("serializable checkpoint")
    }
    fn finalized(&self, block: Block) {
        let mut history = self.history.lock().unwrap();
        if let Some(pending) = history.pending_root {
            if block.slot < pending.slot {
                return;
            }
            if block.slot == pending.slot && block != pending {
                error!("conflicting finalized WAN roots at the same slot: {pending:?}, {block:?}");
                return;
            }
        }
        // The newest native root includes its predecessors in the finalization path.
        history.pending_root = Some(block);
        self.apply_pending_finalized(&mut history);
    }
    fn protect(&self, block: Block) -> bool {
        match self.admit(block) {
            Ok(()) => true,
            Err(e) => {
                debug!("checkpoint pending at {block:?}: {e:#}");
                false
            }
        }
    }
}

use solana_transaction::TransactionVerificationMode;
pub fn key(head: Block) -> [u8; 40] {
    control::boundary(head.slot, head.block_id.as_bytes())
}
pub fn successor(parent: Block, wan: Block) -> Result<Block> {
    Ok(Block {
        slot: parent
            .slot
            .checked_add(1)
            .context("application height overflow")?,
        block_id: wan.block_id,
    })
}
#[cfg(test)]
mod tests {
    use {
        super::*, solana_ledger::genesis_utils::create_genesis_config, solana_pubkey::Pubkey,
        solana_runtime::bank::Bank,
    };

    fn wan_effect(
        store: &Blockstore,
        parent: Block,
        kind: u8,
        application: Block,
        data: &[u8],
    ) -> Block {
        let record = wincode::serialize(&Record {
            parent,
            batch: None,
        })
        .unwrap();
        let raw = control::wrap(&record, kind, &key(application), data);
        wan_record(store, parent, raw)
    }

    pub(super) fn wan_record(store: &Blockstore, parent: Block, raw: Vec<u8>) -> Block {
        use {solana_entry::block_component::LengthPrefixed, solana_hash::Hash};
        let slot = parent.slot + 1;
        let parts = [
            BlockComponent::new_block_header(parent.slot, parent.block_id),
            BlockComponent::BlockMarker(VersionedBlockMarker::new(BlockMarkerV1::CheckpointChunk(
                LengthPrefixed::new(raw),
            ))),
        ];
        let shredder = Shredder::new(slot, parent.slot, 0, 0).unwrap();
        let leader = solana_keypair::Keypair::new();
        let mut chained = Hash::default();
        let mut index = 0;
        for (i, part) in parts.iter().enumerate() {
            let shreds = shredder
                .make_shreds_from_data_slice(
                    &leader,
                    &wincode::serialize(part).unwrap(),
                    i == 1,
                    chained,
                    index,
                    index,
                    &mut Default::default(),
                )
                .unwrap();
            let data: Vec<_> = shreds.into_iter().filter(Shred::is_data).collect();
            index += data.len() as u32;
            chained = data.last().unwrap().merkle_root().unwrap();
            store.insert_shreds(data, true).unwrap();
        }
        Block {
            slot,
            block_id: store
                .get_double_merkle_root(
                    slot,
                    solana_ledger::blockstore_meta::BlockLocation::Original,
                )
                .unwrap()
                .unwrap()
                .into(),
        }
    }

    #[test]
    fn vote_gate_rejects_takeover_at_an_older_application_head() -> Result<()> {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir()?;
        let genesis_path = dir.path().join("genesis");
        let genesis = create_genesis_config(100_000_000);
        solana_ledger::blockstore::create_new_ledger(
            &genesis_path,
            &genesis.genesis_config,
            solana_genesis_utils::MAX_GENESIS_ARCHIVE_UNPACKED_SIZE,
            Default::default(),
        )?;
        let replay = PrimaryReplay::from_genesis(&genesis_path, &dir.path().join("replay"))?;
        let wan = Arc::new(Blockstore::open(&dir.path().join("wan"))?);
        let mut replica = Replica::new(1, wan.clone(), dir.path().join("custody"), replay)?;
        let control_dir = dir.path().join("control");
        control::setup(&control_dir, &[1; 4])?;
        let block = |slot| Block {
            slot,
            block_id: agave_votor_messages::consensus_message::BlockId::new_unique(),
        };
        let old = block(237);
        let new = block(300);
        let voters = (0..3)
            .map(|i| control::Voter::open(&control_dir, i, Duration::from_millis(5)))
            .collect::<Result<Vec<_>>>()?;
        for voter in &voters {
            voter.committed(1, key(old), false)?;
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        let cert = loop {
            if let Some(cert) = voters[0].certificate(&key(old)) {
                break cert;
            }
            ensure!(Instant::now() < deadline, "missing old stall quorum");
            std::thread::sleep(Duration::from_millis(2));
        };
        voters[0].committee.verify(&key(old), &cert)?;
        replica.control = voters.into_iter().next();

        // Seed the result of an already admitted checkpoint. Votor selection and
        // recovery of the checkpoint's finality proof are outside this fixture.
        let parent = block(8);
        {
            let mut history = replica.history.lock().unwrap();
            history.root = Some(parent);
            history.blocks.insert(
                parent,
                Admitted {
                    parent: Block::default(),
                    source: new,
                    head: new,
                    recovering: false,
                },
            );
        }
        let stale = wan_effect(&wan, parent, control::ENTER, old, &cert);
        assert_eq!(
            replica.admit(stale).unwrap_err().to_string(),
            "stale recovery record"
        );
        assert!(!replica.protect(stale));
        let history = replica.history.lock().unwrap();
        assert_eq!(history.blocks[&parent].head, new);
        assert!(!history.blocks[&parent].recovering);
        assert!(!history.blocks.contains_key(&stale));
        Ok(())
    }

    #[test]
    fn finalize_two_successors_from_one_root_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let genesis_path = dir.path().join("genesis");
        let genesis = create_genesis_config(100_000_000);
        solana_ledger::blockstore::create_new_ledger(
            &genesis_path,
            &genesis.genesis_config,
            solana_genesis_utils::MAX_GENESIS_ARCHIVE_UNPACKED_SIZE,
            Default::default(),
        )
        .unwrap();
        let wan = Arc::new(Blockstore::open(&dir.path().join("wan")).unwrap());
        let control_dir = dir.path().join("control");
        control::setup(&control_dir, &[1]).unwrap();
        let open = || {
            let replay =
                PrimaryReplay::from_genesis(&genesis_path, &dir.path().join("replay")).unwrap();
            let mut replica =
                Replica::new(1, wan.clone(), dir.path().join("custody"), replay).unwrap();
            replica.control = Some(
                control::Voter::open(&control_dir, 0, std::time::Duration::from_millis(5)).unwrap(),
            );
            replica
        };
        let replica = open();
        let initial = replica.replay.lock().unwrap().bank();
        let anchor = replica.replay.lock().unwrap().anchor();
        let voter = replica.control.as_ref().unwrap();
        voter.committed(0, key(anchor), false).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let cert = loop {
            if let Some(cert) = voter.certificate(&key(anchor)) {
                break cert;
            }
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(2));
        };
        let takeover = wan_effect(&wan, Block::default(), control::ENTER, anchor, &cert);

        let recipient = Pubkey::new_unique();
        let transfer = |hash| {
            wincode::serialize(&solana_system_transaction::transfer(
                &genesis.mint_keypair,
                &recipient,
                1_000_000,
                hash,
            ))
            .unwrap()
        };
        let first = transfer(initial.last_blockhash());
        assert!(replica.protect(takeover));
        assert!(replica.recovery_bank().is_none());
        assert!(replica.submit_send(anchor, first.clone()).is_err());
        assert!(replica.submit_recovery_transaction(first.clone()).is_err());
        assert!(replica.sends.lock().unwrap().is_empty());

        replica.finalized(takeover);
        assert_eq!(
            replica.recovery_bank().unwrap().1.last_blockhash(),
            initial.last_blockhash()
        );
        // An admitted transaction rejected before commit cannot produce a successor.
        // Check that pressure can still reclaim its queue slot at this hard head.
        let unfunded = solana_system_transaction::transfer(
            &solana_keypair::Keypair::new(),
            &recipient,
            1_000_000,
            initial.last_blockhash(),
        );
        let rejected = replica
            .submit_recovery_transaction(wincode::serialize(&unfunded).unwrap())
            .unwrap();
        {
            let mut history = replica.history.lock().unwrap();
            let state = history.blocks[&takeover];
            assert_eq!(
                replica
                    .propose_recovery(&mut history, state, b"outer")
                    .unwrap(),
                b"outer"
            );
            assert_eq!(history.root, Some(takeover));
        }
        {
            let mut pool = replica.sends.lock().unwrap();
            assert!(pool.contains_key(&rejected));
            assert!(!make_send_room(&mut pool, Hash::new_unique(), 1));
            assert!(make_send_room(&mut pool, initial.last_blockhash(), 1));
            assert!(pool.is_empty());
        }
        let signature = replica.submit_recovery_transaction(first.clone()).unwrap();
        let expired = Instant::now() - RECOVERY_TRANSACTION_TTL;
        replica.sends.lock().unwrap()[&signature].received = expired;
        replica.submit_send(anchor, first.clone()).unwrap();
        let refreshed = replica.sends.lock().unwrap()[&signature].received;
        assert!(refreshed > expired);
        assert_eq!(
            replica.submit_recovery_transaction(first.clone()).unwrap(),
            signature
        );
        assert_eq!(
            replica.sends.lock().unwrap()[&signature].received,
            refreshed
        );
        let conflict = solana_system_transaction::transfer(
            &genesis.mint_keypair,
            &recipient,
            2_000_000,
            initial.last_blockhash(),
        );
        let other = wincode::serialize(&conflict).unwrap();
        replica.submit_send(anchor, other.clone()).unwrap();
        assert_eq!(replica.sends.lock().unwrap().len(), 2);
        // Pack in submission order, including a shared payer, and vote on exactly those bytes.
        let mut history = replica.history.lock().unwrap();
        let state = history.blocks[&takeover];
        let record = replica
            .propose_recovery(&mut history, state, b"outer")
            .unwrap();
        drop(history);
        let (_, effect) = control::split(&record).unwrap();
        let first = effect.unwrap().data.to_vec();
        let members = recovery::transactions(&first).unwrap();
        assert_eq!(members, [transfer(initial.last_blockhash()), other]);
        let block1 = wan_effect(&wan, takeover, control::SUCCESSOR, anchor, &first);
        let app1 = successor(anchor, block1).unwrap();
        let hash = solana_sha256_hasher::hashv(&[
            b"agave-collision/recovery-tick/v1",
            initial.last_blockhash().as_ref(),
            &app1.slot.to_le_bytes(),
            &first,
        ]);
        let second = transfer(hash);
        let block2 = wan_effect(&wan, block1, control::SUCCESSOR, app1, &second);
        let app2 = successor(app1, block2).unwrap();

        // Both successors must be votable before the first native root notification.
        assert!(replica.protect(block1));
        assert!(replica.protect(block2));
        assert_eq!(
            replica.banks.lock().unwrap()[&app2].get_balance(&recipient),
            4_000_000
        );
        let alternate = replica
            .rebuild_bank(&replica.replay.lock().unwrap(), anchor, app1)
            .unwrap();
        let other = solana_system_transaction::transfer(
            &genesis.mint_keypair,
            &recipient,
            7_000_000,
            alternate.last_blockhash(),
        );
        let sibling =
            execute_send(alternate, app2.slot, &wincode::serialize(&other).unwrap()).unwrap();
        assert_eq!(sibling.get_balance(&recipient), 10_000_000);
        assert_eq!(
            replica.banks.lock().unwrap()[&app2].get_balance(&recipient),
            4_000_000
        );
        replica.finalized(block2);
        assert_eq!(replica.history.lock().unwrap().blocks.len(), 1);
        assert_eq!(replica.banks.lock().unwrap().len(), 1);
        assert!(replica.sends.lock().unwrap().is_empty());
        assert!(replica.pending.lock().unwrap().is_empty());
        let last_hash = replica.banks.lock().unwrap()[&app2].last_blockhash();
        assert_eq!(
            replica.banks.lock().unwrap()[&app2].get_balance(&recipient),
            4_000_000
        );
        {
            let mut history = replica.history.lock().unwrap();
            let root = history.blocks[&block2];
            let node = |slot| Block {
                slot,
                block_id: agave_votor_messages::consensus_message::BlockId::new_unique(),
            };
            let live = node(block2.slot + 2);
            let other = node(block2.slot + 1);
            let grandchild = node(block2.slot + 3);
            history.blocks.insert(
                live,
                Admitted {
                    parent: block2,
                    ..root
                },
            );
            history.blocks.insert(
                other,
                Admitted {
                    parent: block1,
                    ..root
                },
            );
            history.blocks.insert(
                grandchild,
                Admitted {
                    parent: other,
                    ..root
                },
            );
            replica.prune(block2, &mut history);
            assert_eq!(
                history.blocks.keys().copied().collect::<Vec<_>>(),
                [block2, live]
            );
        }
        // An obsolete or post-takeover offer cannot repopulate the cache.
        replica.offer(anchor, anchor, Arc::new(vec![]));
        assert!(replica.offers.lock().unwrap().is_empty());
        drop(initial);
        drop(replica);
        let reopened = open();
        reopened.restore(Some(block2)).unwrap();
        let saved = progress::Progress::load(&reopened.dir).unwrap().unwrap();
        let replay =
            PrimaryReplay::from_genesis(&genesis_path, &dir.path().join("legacy-replay")).unwrap();
        let restore = |mut cursor: progress::Progress, committee: Option<&control::Committee>| {
            cursor.restore(&reopened.dir, &replay, committee, |id| {
                read_record(&wan, id)
            })
        };
        assert!(restore(saved, None).is_err());
        let other_dir = dir.path().join("other");
        control::setup(&other_dir, &[1]).unwrap();
        let other = control::Committee::open(&other_dir).unwrap();
        assert!(restore(saved, Some(&other)).is_err());
        // Even if the domain and signer still match, a weight change is a new registration.
        let mut changed = fs::read(control_dir.join("committee")).unwrap();
        changed[32..40].copy_from_slice(&2u64.to_be_bytes());
        fs::write(other_dir.join("committee"), changed).unwrap();
        let reweighted = control::Committee::open(&other_dir).unwrap();
        assert!(restore(saved, Some(&reweighted)).is_err());

        // Legacy recovery cursors must verify the actual takeover before being upgraded.
        let old = wincode::serialize(&saved).unwrap();
        let path = reopened.dir.join("verified-head");
        fs::write(&path, &old).unwrap();
        let legacy = progress::Progress::load(&reopened.dir).unwrap().unwrap();
        assert!(restore(legacy, None).is_err());
        assert!(restore(legacy, Some(&other)).is_err());
        assert_eq!(fs::read(&path).unwrap(), old);
        let committee = &reopened.control.as_ref().unwrap().committee;
        let migrated = restore(legacy, Some(committee)).unwrap();
        assert_eq!(migrated.last_blockhash(), last_hash);
        let bound = progress::Progress::load(&reopened.dir).unwrap().unwrap();
        assert!(restore(bound, Some(&reweighted)).is_err());
        let banks = reopened.banks.lock().unwrap();
        assert_eq!(banks[&app2].get_balance(&recipient), 4_000_000);
        assert_eq!(banks[&app2].last_blockhash(), last_hash);
    }

    #[test]
    fn recovery_executes_versioned_transactions_and_records_instruction_failures() {
        use {
            solana_compute_budget_interface::ComputeBudgetInstruction,
            solana_message::{VersionedMessage, v0},
            solana_signer::Signer,
            solana_system_interface::instruction::transfer,
            solana_transaction::versioned::VersionedTransaction,
        };
        let genesis = create_genesis_config(100_000_000);
        let bank = Arc::new(Bank::new_for_tests(&genesis.genesis_config));
        bank.freeze();
        let bank = recovery::ApplicationBank::isolated(Bank::new_from_parent(
            bank.clone(),
            bank.leader().clone(),
            1,
        ));
        bank.freeze();
        let payer = &genesis.mint_keypair;
        assert_eq!(bank.get_balance(&payer.pubkey()), 100_000_000);
        let recipient = Pubkey::new_unique();
        let message = v0::Message::try_compile(
            &payer.pubkey(),
            &[
                ComputeBudgetInstruction::set_compute_unit_limit(100_000),
                transfer(&payer.pubkey(), &recipient, 2_000_000),
                transfer(&payer.pubkey(), &recipient, 1_000_000),
            ],
            &[],
            bank.last_blockhash(),
        )
        .unwrap();
        let tx = VersionedTransaction::try_new(VersionedMessage::V0(message), &[payer]).unwrap();
        let wire = wincode::serialize(&tx).unwrap();
        let mut bad = tx.clone();
        bad.signatures[0] = Default::default();
        assert!(
            recovery::check_input(
                &bank,
                &wincode::serialize(&bad).unwrap(),
                TransactionVerificationMode::FullVerification
            )
            .is_err()
        );
        let child = execute_send(bank, 2, &wire).unwrap();
        assert_eq!(child.get_balance(&recipient), 3_000_000);
        assert_eq!(
            child.get_signature_status_slot(&tx.signatures[0]),
            Some((2, Ok(())))
        );
        assert!(
            recovery::check_input(&child, &wire, TransactionVerificationMode::FullVerification)
                .is_err()
        );
        let fails = solana_system_transaction::transfer(
            payer,
            &recipient,
            u64::MAX,
            child.last_blockhash(),
        );
        let grandchild = execute_send(child, 3, &wincode::serialize(&fails).unwrap()).unwrap();
        assert!(matches!(
            grandchild.get_signature_status_slot(&fails.signatures[0]),
            Some((3, Err(_)))
        ));
        assert_eq!(grandchild.get_balance(&recipient), 3_000_000);
    }

    #[test]
    fn recovery_transfers_get_distinct_recent_blockhashes() {
        let genesis = create_genesis_config(100_000_000);
        let bank =
            recovery::ApplicationBank::isolated(Bank::new_for_tests(&genesis.genesis_config));
        bank.freeze();
        let recipient = Pubkey::new_unique();
        let transfer = |bank: &Bank| {
            solana_system_transaction::transfer(
                &genesis.mint_keypair,
                &recipient,
                1_000_000,
                bank.last_blockhash(),
            )
        };
        let first = transfer(&bank);
        let child = execute_send(bank.clone(), 1, &wincode::serialize(&first).unwrap()).unwrap();
        assert!(child.is_complete());
        assert_ne!(bank.last_blockhash(), child.last_blockhash());
        let next = transfer(&child);
        assert_ne!(first.signatures, next.signatures);
        let second = execute_send(child, 2, &wincode::serialize(&next).unwrap()).unwrap();
        assert_eq!(second.get_balance(&recipient), 2_000_000);
    }
}
