//! Execute streamed blocks on unrooted native banks. WAN finality selects the
//! chain to persist in the source ledger.
use {
    super::{
        PrimaryReplay, Replica,
        recovery::ApplicationBank,
        stream::{self, Custody, Seal},
    },
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    crossbeam_channel::{Receiver, Sender},
    solana_hash::Hash,
    solana_ledger::{
        blockstore::Blockstore,
        blockstore_meta::BlockLocation,
        blockstore_processor::{
            ConfirmationProgress, ReplayVerificationWorkerPool, process_single_slot,
            replay_start_index, set_alpenglow_ticks,
        },
    },
    solana_runtime::bank::Bank,
    std::{
        collections::{BTreeMap, BTreeSet},
        io,
        path::Path,
        sync::{Arc, Mutex, Weak},
        thread,
        time::{Duration, Instant},
    },
};

type Key = (Block, Hash);
enum State {
    Pending {
        raw: Arc<Vec<u8>>,
        missing: Option<Block>,
    },
    Ready(Block, Option<ApplicationBank>),
    Invalid,
}

pub(super) enum Preparation {
    Pending(Option<Block>),
    Ready(Block, Option<ApplicationBank>),
    Invalid,
}

pub(super) struct SourceReplay {
    states: Arc<Mutex<BTreeMap<Key, State>>>,
    wake: Sender<()>,
    finality: Arc<Mutex<Option<(Block, bool)>>>,
}
impl SourceReplay {
    pub fn new() -> (Self, Receiver<()>) {
        let (wake, requests) = crossbeam_channel::bounded(1);
        (
            Self {
                states: Arc::default(),
                wake,
                finality: Arc::default(),
            },
            requests,
        )
    }

    pub fn start(&self, dir: &Path, replica: &Arc<Replica>, requests: Receiver<()>) -> Result<()> {
        let temp = tempfile::Builder::new()
            .prefix("unrooted-")
            .tempdir_in(dir)?;
        let speculative = Blockstore::open(temp.path())?;
        let replay = replica.replay.lock().unwrap().clone();
        let custody = replica.custody.clone().context("missing source custody")?;
        let recovery = replica.control.is_some();
        let proposal_update = replica.proposal_update.clone();
        let jobs = self.states.clone();
        let committed = self.finality.clone();
        let replica = Arc::downgrade(replica);
        thread::Builder::new()
            .name("source-replay".into())
            .spawn(move || {
                let _temp = temp;
                let mut worker = Worker {
                    replay,
                    custody,
                    speculative,
                    recovery,
                    jobs,
                    proposal_update,
                    replica,
                    pool: ReplayVerificationWorkerPool::new(
                        thread::available_parallelism().unwrap_or(std::num::NonZeroUsize::MIN),
                    ),
                };
                worker.run(requests, committed);
            })?;
        Ok(())
    }

    pub fn request(
        &self,
        parent: Block,
        raw: &[u8],
        wan: Option<Block>,
    ) -> Result<(Block, Option<ApplicationBank>)> {
        match self.prepare(parent, raw) {
            Preparation::Ready(head, bank) => Ok((head, bank)),
            Preparation::Invalid => anyhow::bail!("invalid source checkpoint"),
            Preparation::Pending(missing) => {
                if let (Some(id), Some(source)) = (wan, missing) {
                    stream::trace_pair("blocked", id, source);
                }
                anyhow::bail!("source replay pending");
            }
        }
    }

    /// Schedule replay if necessary and report the current result.
    pub(super) fn prepare(&self, parent: Block, raw: &[u8]) -> Preparation {
        let key = (parent, solana_sha256_hasher::hash(raw));
        let mut states = self.states.lock().unwrap();
        match states.entry(key).or_insert_with(|| {
            let _ = self.wake.try_send(());
            State::Pending {
                raw: Arc::new(raw.to_vec()),
                missing: None,
            }
        }) {
            State::Ready(head, bank) => Preparation::Ready(*head, bank.clone()),
            State::Invalid => Preparation::Invalid,
            State::Pending { missing, .. } => Preparation::Pending(*missing),
        }
    }

    pub(super) fn ready(&self, parent: Block, raw: &[u8]) -> bool {
        let key = (parent, solana_sha256_hasher::hash(raw));
        matches!(
            self.states.lock().unwrap().get(&key),
            Some(State::Ready(..))
        )
    }

    pub(super) fn forget_invalid(&self, parent: Block, raw: &[u8]) -> bool {
        let key = (parent, solana_sha256_hasher::hash(raw));
        let mut states = self.states.lock().unwrap();
        if matches!(states.get(&key), Some(State::Invalid)) {
            states.remove(&key);
            true
        } else {
            false
        }
    }
    pub fn prune(&self, head: Block, recovering: bool) {
        let mut finalized = self.finality.lock().unwrap();
        if *finalized != Some((head, recovering)) {
            *finalized = Some((head, recovering));
            let _ = self.wake.try_send(());
        }
        drop(finalized);
        self.states
            .lock()
            .unwrap()
            .retain(|(parent, _), _| !recovering && parent.slot >= head.slot);
    }
}
struct Worker {
    replay: Arc<PrimaryReplay>,
    custody: Arc<Custody>,
    speculative: Blockstore,
    pool: ReplayVerificationWorkerPool,
    recovery: bool,
    jobs: Arc<Mutex<BTreeMap<Key, State>>>,
    proposal_update: Sender<()>,
    replica: Weak<Replica>,
}

fn retry_finalized(replica: &Weak<Replica>) {
    if let Some(replica) = replica.upgrade() {
        replica.apply_pending_finalized(&mut replica.history.lock().unwrap());
    }
}

impl Worker {
    fn run(&mut self, requests: Receiver<()>, finality: Arc<Mutex<Option<(Block, bool)>>>) {
        let mut waiting = BTreeMap::<Block, BTreeSet<Block>>::new();
        let mut resumed = Vec::new();
        loop {
            let pending = self
                .jobs
                .lock()
                .unwrap()
                .values()
                .any(|s| matches!(s, State::Pending { .. }));
            let finalized = *finality.lock().unwrap();
            let mut needs_commit = false;
            if let Some((head, recovering)) = finalized {
                if head.slot > self.replay.bank().slot() {
                    if let Err(e) = self.commit(head) {
                        log::warn!("cannot persist finalized source: {e:#}");
                        needs_commit = true;
                    } else {
                        // A successor may need this source bank to be rooted.
                        retry_finalized(&self.replica);
                    }
                }
                if recovering && !needs_commit {
                    // LAN packets can still arrive after a takeover. Discard their
                    // replay notifications until the replica shuts down.
                    loop {
                        crossbeam_channel::select! {
                            recv(requests) -> msg => if msg.is_err() { return; },
                            recv(self.custody.arrivals) -> msg => if msg.is_err() { return; },
                        }
                    }
                }
            }
            let timeout = if pending || needs_commit {
                crossbeam_channel::after(Duration::from_millis(100))
            } else {
                crossbeam_channel::never()
            };
            let mut arrivals = std::mem::take(&mut resumed);
            if arrivals.is_empty() {
                crossbeam_channel::select! {
                recv(requests) -> msg => if msg.is_err() { break; },
                recv(self.custody.arrivals) -> msg => {
                    let Ok(id) = msg else { break };
                    arrivals.push(id);
                },
                recv(timeout) -> _ => {},
                }
            }
            while let Some(id) = arrivals.pop() {
                if id.slot <= self.replay.bank().slot() {
                    continue;
                }
                let Ok(parent) = self.custody.parent(id) else {
                    continue;
                };
                if self.bank(parent).is_none() {
                    waiting.entry(parent).or_default().insert(id);
                    // A restart can leave the predecessor on disk without a new
                    // arrival event. Otherwise opening it requests native-source repair.
                    if parent.slot > self.replay.bank().slot()
                        && self.custody.parent(parent).is_ok()
                    {
                        arrivals.push(parent);
                    }
                } else if self.execute(parent, id, false).is_ok()
                    && let Some(children) = waiting.remove(&id)
                {
                    arrivals.extend(children);
                }
            }
            let jobs: Vec<_> = self
                .jobs
                .lock()
                .unwrap()
                .iter()
                .filter_map(|(key, state)| match state {
                    State::Pending { raw, .. } => Some((*key, raw.clone())),
                    _ => None,
                })
                .collect();
            let mut replay_completed = false;
            for (key, raw) in jobs {
                let mut missing = None;
                let result = self.prepare(key.0, &raw, &mut missing);
                let mut jobs = self.jobs.lock().unwrap();
                let Some(state) = jobs.get_mut(&key) else {
                    continue;
                };
                match result {
                    Ok((id, bank)) => {
                        *state = State::Ready(id, bank);
                        replay_completed = true;
                        #[cfg(feature = "handover-test")]
                        stream::trace_pair("ready", id, key.0);
                        let _ = self.proposal_update.try_send(());
                        if let Some(children) = waiting.remove(&id) {
                            resumed.extend(children);
                        }
                    }
                    Err(err) if missing.is_some() => {
                        if let State::Pending { missing: prev, .. } = state {
                            if *prev == missing {
                                continue;
                            }
                            *prev = missing;
                        }
                        log::debug!("waiting for checkpoint source: {err:#}");
                    }
                    Err(err) if err.downcast_ref::<io::Error>().is_some() => continue,
                    Err(err) => {
                        log::warn!("invalid source checkpoint: {err:#}");
                        *state = State::Invalid;
                        let _ = self.proposal_update.try_send(());
                    }
                }
                drop(jobs);
                let _ = self.custody.notify.try_send(());
            }
            if replay_completed {
                retry_finalized(&self.replica);
            }
            let root = self.replay.bank().slot();
            waiting.retain(|parent, _| parent.slot >= root);
        }
    }

    fn bank(&self, id: Block) -> Option<Arc<Bank>> {
        self.replay
            .forks
            .read()
            .unwrap()
            .get(id.slot)
            .filter(|bank| bank.is_frozen() && bank.block_id() == Some(id.block_id))
    }
    fn rooted(&self, id: Block) -> Result<bool> {
        if id == self.replay.anchor() {
            return Ok(true);
        }
        Ok(self.replay.store.is_root(id.slot)
            && self
                .replay
                .store
                .get_double_merkle_root(id.slot, BlockLocation::Original)?
                == Some(id.block_id.to_hash()))
    }
    fn source_store(&self, id: Block) -> Result<&Blockstore> {
        if self
            .custody
            .ledger
            .get_double_merkle_root(id.slot, BlockLocation::Original)?
            == Some(id.block_id.to_hash())
        {
            Ok(&self.custody.ledger)
        } else {
            // Repair can supply a block absent from the Turbine ledger, including
            // a certified alternative at a slot occupied by another original.
            Ok(&self.speculative)
        }
    }
    fn execute(&self, parent: Block, id: Block, certified: bool) -> Result<()> {
        if self.bank(id).is_some() {
            return Ok(());
        }
        ensure!(id.slot > self.replay.bank().slot(), "source behind root");
        let parent_bank = self
            .bank(parent)
            .context("source parent has not executed")?;
        let original = self.custody.read(id)?;
        ensure!(original.parent == parent, "wrong source parent");
        let (authenticated, shreds) =
            original
                .data
                .authenticate(parent, &parent_bank, self.replay.version)?;
        ensure!(authenticated == id, "wrong original");
        let mut forks = self.replay.forks.write().unwrap();
        if forks.get(id.slot).is_some() {
            // BankForks and AccountsDb identify a bank by slot. Replace an
            // unrooted equivocation only when the certificate selects its sibling.
            ensure!(certified, "competing source block");
            let mut descendants: Vec<_> = forks
                .descendants()
                .remove(&id.slot)
                .unwrap_or_default()
                .into_iter()
                .collect();
            descendants.sort_unstable_by(|a, b| b.cmp(a));
            for slot in descendants.into_iter().chain([id.slot]) {
                forks.clear_bank(slot, false);
            }
        }
        let migration = forks.migration_status();
        drop(forks);
        let store = self.source_store(id)?;
        if std::ptr::eq(store, &self.speculative) {
            if self.speculative.meta(id.slot)?.is_some() {
                self.speculative.clear_unconfirmed_slot(id.slot);
            }
            self.speculative.insert_shreds(shreds, false)?;
        }
        let meta = store.meta(id.slot)?.context("missing source slot")?;
        ensure!(
            meta.is_full()
                && meta.parent_slot == Some(parent.slot)
                && meta.parent_block_id == parent.block_id.to_hash(),
            "invalid effective source parent"
        );
        let leader = self
            .replay
            .schedule
            .slot_leader_at(id.slot, Some(&parent_bank))
            .context("missing source leader")?;
        let mut progress = ConfirmationProgress::new(parent_bank.last_blockhash());
        let child = Bank::new_from_parent(parent_bank, leader, id.slot);
        set_alpenglow_ticks(&child, &migration);
        progress.num_shreds = replay_start_index(&child, &meta, &migration);
        let bank = self.replay.forks.write().unwrap().insert(child);
        let result = process_single_slot(
            store,
            &bank,
            self.replay.version,
            &self.pool,
            &self.replay.options,
            &mut progress,
            None,
            None,
            &mut Default::default(),
            &migration,
        );
        if result.is_err() || !bank.is_frozen() || bank.block_id() != Some(id.block_id) {
            let _ = progress.wait_for_all_verification_results(&mut 0, &mut 0);
            bank.quiesce_transaction_execution();
            drop(bank);
            self.replay
                .forks
                .write()
                .unwrap()
                .clear_bank(id.slot, false);
            result?;
            anyhow::bail!("source replay did not freeze the expected block");
        }
        stream::trace("executed", id);
        Ok(())
    }
    fn prepare(
        &self,
        parent: Block,
        raw: &[u8],
        missing: &mut Option<Block>,
    ) -> Result<(Block, Option<ApplicationBank>)> {
        if self.bank(parent).is_none() && !self.rooted(parent)? {
            return Err(
                io::Error::new(io::ErrorKind::WouldBlock, "checkpoint parent unavailable").into(),
            );
        }
        let seal = Seal::decode(raw)?.context("missing source seal")?;
        let mut cursor = seal.tip(parent, &self.replay)?;
        let mut path = Vec::new();
        while cursor != parent {
            ensure!(cursor.slot > parent.slot, "wrong checkpoint ancestry");
            path.push(cursor);
            cursor = self.custody.parent(cursor).inspect_err(|e| {
                if e.downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == io::ErrorKind::NotFound)
                {
                    *missing = Some(cursor);
                }
            })?;
        }
        path.reverse();
        let count = seal.count as usize;
        ensure!(
            path.get(count - 1) == Some(&seal.last),
            "wrong checkpoint extent"
        );
        let mut prev = parent;
        let root = self.replay.bank().slot();
        for &id in &path {
            if id.slot <= root {
                ensure!(self.rooted(id)?, "source conflicts with certified history");
                let meta = self
                    .replay
                    .store
                    .meta(id.slot)?
                    .context("missing certified source")?;
                ensure!(
                    meta.parent_slot == Some(prev.slot)
                        && meta.parent_block_id == prev.block_id.to_hash(),
                    "wrong certified parent"
                );
            } else {
                self.execute(prev, id, true)?;
                let bank = self.bank(id).context("missing executed source")?;
                ensure!(
                    bank.parent_slot() == prev.slot
                        && bank.parent_block_id() == Some(prev.block_id),
                    "wrong executed ancestry"
                );
            }
            prev = id;
        }
        let bank = if self.recovery {
            Some(match self.bank(seal.last) {
                Some(bank) => self.replay.source_bank(bank),
                None => self.replay.restore(seal.last)?,
            })
        } else {
            None
        };
        Ok((seal.last, bank))
    }

    // Only WAN finality chooses the durable branch. Offers may equivocate.
    fn commit(&self, last: Block) -> Result<()> {
        let root = self.replay.bank();
        let parent = Block {
            slot: root.slot(),
            block_id: root.block_id().context("missing replay root")?,
        };
        let mut cursor = last;
        let mut slots = Vec::new();
        while cursor != parent {
            ensure!(
                cursor.slot > parent.slot,
                "finalized source conflicts with replay root"
            );
            slots.push(cursor);
            cursor = self.custody.parent(cursor)?;
        }
        slots.reverse();
        let mut prev = parent;
        for &id in &slots {
            self.execute(prev, id, true)?;
            prev = id;
        }
        for &id in &slots {
            self.replay.stage(
                id,
                &self
                    .source_store(id)?
                    .get_data_shreds_for_slot(id.slot, 0)?,
            )?;
        }
        self.replay
            .store
            .set_roots(slots.iter().map(|id| &id.slot))?;
        self.replay.sync()?;
        let head = self.bank(last).context("missing certified bank")?;
        self.replay.schedule.set_root(&head);
        head.root_program_cache(&self.replay.forks.read().unwrap());
        self.replay
            .forks
            .write()
            .unwrap()
            .set_root(head.slot(), None, None);
        self.speculative.purge_slots(
            root.slot() + 1,
            head.slot(),
            solana_ledger::blockstore::PurgeType::Exact,
        )?;
        Ok(())
    }
}

/// Finish an interrupted write to the source replay ledger from the durable hard cursor.
///
/// Replay can make a checkpoint eligible for voting before the originals
/// directory has synced. Recovery from local disk loss assumes a reachable
/// honest peer retains each missing original by its exact block ID.
pub(super) fn restore_source(replay: &PrimaryReplay, custody: &Custody, last: Block) -> Result<()> {
    let repair_deadline = Instant::now() + Duration::from_secs(30);
    let mut cursor = last;
    let mut chain = Vec::new();
    while cursor != replay.anchor() {
        if replay.store.is_root(cursor.slot)
            && replay
                .store
                .get_double_merkle_root(cursor.slot, BlockLocation::Original)?
                == Some(cursor.block_id.to_hash())
        {
            break;
        }
        chain.push(cursor);
        cursor = restore_original(cursor, repair_deadline, |id| custody.parent(id))?;
    }
    replay.restore(cursor)?;
    for id in chain.into_iter().rev() {
        let original = restore_original(id, repair_deadline, |id| custody.read(id))?;
        ensure!(original.parent == cursor, "wrong saved source parent");
        let block = original
            .data
            .authenticate(cursor, &replay.bank(), replay.version)?;
        ensure!(block.0 == id, "wrong saved source block");
        replay.apply_verified(
            cursor,
            super::VerifiedBatch {
                blocks: vec![block],
            },
        )?;
        cursor = id;
    }
    Ok(())
}

fn restore_original<T>(
    id: Block,
    deadline: Instant,
    mut read: impl FnMut(Block) -> Result<T>,
) -> Result<T> {
    loop {
        let result = read(id);
        let missing = result.as_ref().is_err_and(|error| {
            error
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::NotFound)
        });
        if !missing {
            return result.with_context(|| format!("reading saved source block {id:?}"));
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return result
                .with_context(|| format!("timed out repairing saved source block {id:?}"));
        }
        // The custody read already requested repair. Wait before checking the
        // file again so startup does not flood the background repair queue.
        thread::sleep(left.min(Duration::from_secs(1)));
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::checkpoint::{Cadence, Checkpoint, OfferDecision, Replica},
        solana_entry::block_component::BlockFinalizationCert,
        std::time::Instant,
    };

    #[test]
    fn restore_waits_for_the_exact_missing_original() -> Result<()> {
        let block = Block {
            slot: 7,
            ..Block::default()
        };
        let (request, requests) = std::sync::mpsc::sync_channel(1);
        let dir = tempfile::tempdir()?;
        let original = dir.path().join("original");
        thread::scope(|scope| {
            let destination = &original;
            let writer = scope.spawn(move || -> Result<()> {
                assert_eq!(requests.recv_timeout(Duration::from_secs(2))?, block);
                std::fs::write(destination, b"original")?;
                Ok(())
            });
            let bytes = restore_original(block, Instant::now() + Duration::from_secs(5), |id| {
                std::fs::read(&original).map_err(|error| {
                    let _ = request.try_send(id);
                    error.into()
                })
            })?;
            writer.join().unwrap()?;
            assert_eq!(bytes, b"original");
            Ok(())
        })
    }

    fn adaptive_replica(dir: &Path, blocks: u32) -> Result<Replica> {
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
        let mut replica = Replica::new(1, wan, dir.join("custody"), replay)?;
        replica.source = Some(SourceReplay::new().0);
        replica.cadence = Some(Cadence {
            blocks,
            age: Duration::from_millis(450),
        });
        Ok(replica)
    }

    fn offer(replica: &Replica, parent: Block, last: Block, ready: bool) -> Result<()> {
        let bytes = Arc::new(
            Seal {
                parent,
                last,
                count: 1,
                certificate: BlockFinalizationCert::new_for_tests(),
            }
            .encode()?,
        );
        assert_eq!(
            replica.offer(parent, last, bytes.clone()),
            OfferDecision::Retained
        );
        if ready {
            let states = &replica.source.as_ref().unwrap().states;
            states.lock().unwrap().insert(
                (parent, solana_sha256_hasher::hash(&bytes)),
                State::Ready(last, None),
            );
        }
        Ok(())
    }

    #[test]
    fn adaptive_repair_follows_ready_offers_before_native_admission() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut replica = adaptive_replica(dir.path(), 3)?;
        let anchor = replica.replay.lock().unwrap().anchor();
        let first = Block::new_unique(anchor.slot + 1);
        let second = Block::new_unique(first.slot + 1);
        let third = Block::new_unique(second.slot + 1);

        assert_eq!(replica.missing_offer_parents(), vec![anchor]);
        offer(&replica, anchor, first, true)?;
        assert_eq!(replica.missing_offer_parents(), vec![first]);
        offer(&replica, first, second, true)?;
        assert_eq!(replica.missing_offer_parents(), vec![second]);
        offer(&replica, second, third, false)?;
        assert_eq!(replica.missing_offer_parents(), vec![second]);
        assert!(replica.history.lock().unwrap().blocks.is_empty());

        replica.cadence.as_mut().unwrap().blocks = 2;
        assert!(replica.missing_offer_parents().is_empty());
        replica.cadence = None;
        assert!(replica.missing_offer_parents().is_empty());
        Ok(())
    }

    #[test]
    fn neutral_child_finalizes_after_parent_replay_without_another_root() -> Result<()> {
        use {
            super::super::{
                Record, control, key, progress::Progress, read_record, tests::wan_record,
            },
            solana_runtime::checkpoint::CheckpointPolicy,
        };

        let dir = tempfile::tempdir()?;
        let mut replica = adaptive_replica(dir.path(), 4)?;
        let control_dir = dir.path().join("control");
        control::setup(&control_dir, &[1])?;
        replica.control = Some(control::Voter::open(
            &control_dir,
            0,
            Duration::from_secs(10),
        )?);
        let replica = Arc::new(replica);
        let source_parent = replica.replay.lock().unwrap().anchor();
        let source_tip = Block::new_unique(source_parent.slot + 1);
        let native_parent = Block {
            slot: replica.start - 1,
            ..Block::default()
        };
        let neutral = wan_record(&replica.wan, native_parent, replica.propose(native_parent));
        let batch = vec![1, 2, 3];
        let parent = wan_record(
            &replica.wan,
            neutral,
            wincode::serialize(&Record {
                parent: neutral,
                batch: Some(batch.clone()),
            })?,
        );
        let child = wan_record(&replica.wan, parent, replica.propose(parent));
        let record = read_record(&replica.wan, child)?;
        assert!(record.record.batch.is_none());
        assert!(record.effect.is_none());
        assert!(!replica.protect(child));

        replica.finalized(parent);
        replica.finalized(child);
        replica.finalized(parent);
        assert_eq!(replica.history.lock().unwrap().pending_root, Some(child));
        assert_eq!(Progress::load(&replica.dir)?.unwrap().native, neutral);
        let voter = replica.control.as_ref().unwrap();
        assert!(
            voter
                .committed(neutral.slot, key(source_tip), false)
                .is_err()
        );

        replica
            .source
            .as_ref()
            .unwrap()
            .states
            .lock()
            .unwrap()
            .insert(
                (source_parent, solana_sha256_hasher::hash(&batch)),
                State::Ready(source_tip, None),
            );
        retry_finalized(&Arc::downgrade(&replica));
        let saved = Progress::load(&replica.dir)?.context("no saved WAN root after replay")?;
        assert_eq!(saved.native, child);
        assert_eq!(saved.application, source_tip);
        assert!(replica.protect(child));
        let history = replica.history.lock().unwrap();
        assert_eq!(history.root, Some(child));
        assert!(history.pending_root.is_none());
        assert_eq!(history.blocks[&child].head, source_tip);
        assert!(!history.blocks[&child].recovering);
        Ok(())
    }

    #[test]
    fn expired_batch_waits_for_its_exact_range_to_finish_replay() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let replica = adaptive_replica(dir.path(), 8)?;
        let anchor = replica.replay.lock().unwrap().anchor();
        let first = Block::new_unique(anchor.slot + 1);
        let second = Block::new_unique(first.slot + 1);
        let third = Block::new_unique(second.slot + 1);
        offer(&replica, anchor, first, true)?;
        offer(&replica, first, second, true)?;
        replica.offers.lock().unwrap().get_mut(&anchor).unwrap()[0].received =
            Instant::now() - Duration::from_secs(1);

        let select = || {
            replica.checkpoint(
                anchor,
                &mut replica.history.lock().unwrap().checkpoint_batches,
            )
        };
        assert!(matches!(select(), Checkpoint::Waiting));
        let chosen = replica.history.lock().unwrap().checkpoint_batches[&anchor]
            .bytes
            .clone();
        let seal = Seal::decode(&chosen)?.unwrap();
        assert_eq!((seal.parent, seal.last, seal.count), (anchor, second, 2));

        offer(&replica, second, third, true)?;
        assert!(matches!(select(), Checkpoint::Waiting));
        let states = &replica.source.as_ref().unwrap().states;
        states.lock().unwrap().insert(
            (anchor, solana_sha256_hasher::hash(&chosen)),
            State::Ready(second, None),
        );
        assert!(matches!(select(), Checkpoint::Ready(bytes) if bytes == chosen));
        Ok(())
    }
}
