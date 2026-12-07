//! Fixed-roster Collision checkpoints carried by native Agave block markers.

use {
    agave_shred_wire_format::constants::DATA_SHREDS_PER_FEC_BLOCK,
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    solana_entry::block_component::BlockFinalizationCert,
    solana_genesis_config::GenesisConfig,
    solana_hash::Hash,
    solana_ledger::{
        bank_forks_utils::load_bank_forks_from_genesis,
        blockstore::Blockstore,
        blockstore_meta::BlockLocation,
        blockstore_processor::{ProcessOptions, process_blockstore_from_root},
        leader_schedule_cache::LeaderScheduleCache,
        shred::{Shred, merkle_tree::MerkleTree},
    },
    solana_runtime::{
        bank::Bank, bank_forks::BankForks, leader_schedule_utils::slot_leader_at,
        validated_block_finalization::ValidatedBlockFinalizationCert,
    },
    solana_sha256_hasher::hashv,
    solana_unified_scheduler_pool::DefaultSchedulerPool,
    std::{
        fs,
        path::Path,
        sync::{Arc, RwLock},
    },
    wincode::{SchemaRead, SchemaWrite},
};

#[derive(Clone, Debug, SchemaRead, SchemaWrite)]
pub struct PrimaryBlock {
    pub slot: u64,
    pub shreds: Vec<Vec<u8>>,
}

impl PrimaryBlock {
    pub fn read(store: &Blockstore, slot: u64) -> Result<Self> {
        let shreds = store
            .get_data_shreds_for_slot(slot, 0)?
            .into_iter()
            .map(|s| s.payload().as_ref().to_vec())
            .collect();
        Ok(Self { slot, shreds })
    }

    // Compute the same double-Merkle root as Blockstore before inserting untrusted bytes.
    pub(super) fn authenticate(
        self,
        parent: Block,
        bank: &Bank,
        version: u16,
    ) -> Result<(Block, Vec<Shred>)> {
        let slot = self.slot;
        ensure!(slot > parent.slot, "source height does not advance");
        let leader = slot_leader_at(slot, bank).context("unknown source leader")?;
        let n = self.shreds.len();
        ensure!(n > 0, "empty block");
        let mut roots = Vec::new();
        let mut shreds = Vec::with_capacity(n);
        for (i, bytes) in self.shreds.into_iter().enumerate() {
            let shred =
                Shred::new_from_serialized_shred(bytes).map_err(|e| anyhow::anyhow!("{e}"))?;
            shred.sanitize().map_err(|e| anyhow::anyhow!("{e}"))?;
            let first = i / DATA_SHREDS_PER_FEC_BLOCK * DATA_SHREDS_PER_FEC_BLOCK;
            ensure!(
                shred.is_data()
                    && shred.slot() == slot
                    && shred.version() == version
                    && shred.index() as usize == i
                    && shred.fec_set_index() as usize == first
                    && shred.last_in_slot() == (i + 1 == n),
                "invalid shred at {slot}/{i}"
            );
            let root = shred.merkle_root().map_err(|e| anyhow::anyhow!("{e}"))?;
            if i == first {
                ensure!(shred.verify(&leader), "invalid signature at {slot}/{i}");
                roots.push(root);
            } else {
                // merkle_root() recomputes the leaf and path for this particular payload.
                ensure!(roots.last() == Some(&root), "conflicting FEC commitment");
            }
            shreds.push(shred);
        }
        let fec_count = u32::try_from(roots.len())?;
        roots.push(hashv(&[
            &parent.slot.to_le_bytes(),
            parent.block_id.as_bytes(),
            &fec_count.to_le_bytes(),
        ]));
        let len = roots.len();
        let tree = MerkleTree::try_new_with_len(roots.into_iter().map(Ok), len)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok((
            Block {
                slot,
                block_id: (*tree.root()).into(),
            },
            shreds,
        ))
    }
}

#[derive(Debug, SchemaRead, SchemaWrite)]
pub struct Batch {
    pub blocks: Vec<PrimaryBlock>,
    pub count: u32,
    pub certificate: BlockFinalizationCert,
}

pub struct VerifiedBatch {
    pub blocks: Vec<(Block, Vec<Shred>)>,
}
impl Batch {
    pub fn verify(self, mut parent: Block, bank: &Bank, version: u16) -> Result<VerifiedBatch> {
        let n = self.count as usize;
        ensure!(n > 0 && n <= self.blocks.len(), "invalid checkpoint length");
        let certified =
            ValidatedBlockFinalizationCert::try_from_footer(self.certificate, bank, version)?
                .block();
        let mut blocks = Vec::with_capacity(n);
        for (i, b) in self.blocks.into_iter().enumerate() {
            let (id, shreds) = b.authenticate(parent, bank, version)?;
            parent = id;
            if i < n {
                blocks.push((id, shreds));
            }
        }
        ensure!(
            parent == certified,
            "certificate does not commit this suffix"
        );
        Ok(VerifiedBatch { blocks })
    }
}

/// Independent native SVM ledger, starting at an explicitly registered trust anchor.
pub struct PrimaryReplay {
    pub(super) store: Blockstore,
    genesis: GenesisConfig,
    pub(super) forks: Arc<RwLock<BankForks>>,
    pub(super) schedule: Arc<LeaderScheduleCache>,
    pub(super) version: u16,
    pub(super) options: ProcessOptions,
    pub(super) anchor: Block,
}
impl PrimaryReplay {
    pub fn open(
        genesis: &GenesisConfig,
        bootstrap: &Blockstore,
        anchor: Block,
        state_hash: Hash,
        dir: &Path,
    ) -> Result<Self> {
        let replay = Self::bootstrap(genesis, bootstrap, anchor.slot, dir)?;
        let bank = replay.bank();
        ensure!(
            replay.anchor == anchor && bank.hash() == state_hash,
            "bootstrap replay disagrees with anchor"
        );
        Ok(replay)
    }

    /// Start solely from the public devnet genesis and its original slot-zero shreds.
    pub fn from_genesis(ledger: &Path, dir: &Path) -> Result<Self> {
        use solana_genesis_utils::{MAX_GENESIS_ARCHIVE_UNPACKED_SIZE, open_genesis_config};
        let config = open_genesis_config(ledger, MAX_GENESIS_ARCHIVE_UNPACKED_SIZE)?;
        let bootstrap = super::network::read_ledger(ledger)?;
        Self::bootstrap(&config, &bootstrap, 0, dir)
    }

    fn bootstrap(
        genesis: &GenesisConfig,
        bootstrap: &Blockstore,
        slot: u64,
        dir: &Path,
    ) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let store = Blockstore::open(&dir.join("ledger"))?;
        let mut slots = vec![slot];
        while let Some(slot) = slots.last().copied().filter(|s| *s > 0) {
            let parent = bootstrap
                .meta(slot)?
                .and_then(|m| m.parent_slot)
                .context("missing bootstrap parent")?;
            ensure!(parent < slot, "invalid bootstrap ancestry");
            slots.push(parent);
        }
        slots.reverse();
        for &slot in &slots {
            store.insert_shreds(bootstrap.get_data_shreds_for_slot(slot, 0)?, true)?;
        }
        store.set_roots(slots.iter())?;
        store.sync_wal()?;
        let options = ProcessOptions {
            run_verification: true,
            abort_on_invalid_block: true,
            ..Default::default()
        };
        let accounts = dir.join("accounts");
        fs::create_dir_all(&accounts)?;
        let forks = Self::load_forks(genesis, &store, vec![accounts], &options)?;
        let schedule = LeaderScheduleCache::new_from_bank(&forks.read().unwrap().root_bank());
        let version = solana_shred_version::compute_shred_version(&genesis.hash(), None);
        let mut replay = Self {
            genesis: genesis.clone(),
            store,
            forks,
            schedule: Arc::new(schedule),
            version,
            options,
            anchor: Block::default(),
        };
        replay.advance(slot)?;
        let bank = replay.bank();
        ensure!(
            bank.slot() == slot,
            "bootstrap did not reach registered slot"
        );
        replay.anchor = Block {
            slot,
            block_id: bank.block_id().context("missing bootstrap block ID")?,
        };
        Ok(replay)
    }
    fn load_forks(
        genesis: &GenesisConfig,
        store: &Blockstore,
        accounts: Vec<std::path::PathBuf>,
        options: &ProcessOptions,
    ) -> Result<Arc<RwLock<BankForks>>> {
        let (forks, _) = load_bank_forks_from_genesis(
            genesis,
            store,
            accounts,
            options,
            None,
            None,
            None,
            Arc::default(),
        )?;
        forks
            .write()
            .unwrap()
            .install_scheduler_pool(DefaultSchedulerPool::new(None, None, None, None, None));
        Ok(forks)
    }

    /// Recovery siblings can reuse the same application slot. Native AccountsDb
    /// is indexed by slot, so a second branch needs an independent account store.
    pub fn independent_bank(&self, source: Block) -> Result<super::recovery::ApplicationBank> {
        ensure!(
            source.slot >= self.anchor.slot && self.store.is_root(source.slot),
            "unknown recovery source root"
        );
        let forks = Self::load_forks(&self.genesis, &self.store, vec![], &self.options)?;
        let schedule = LeaderScheduleCache::new_from_bank(&forks.read().unwrap().root_bank());
        let options = ProcessOptions {
            halt_at_slot: Some(source.slot),
            ..self.options.clone()
        };
        process_blockstore_from_root(
            &self.store,
            &forks,
            self.version,
            &schedule,
            &options,
            None,
            None,
            None,
        )?;
        let bank = forks.read().unwrap().root_bank();
        ensure!(
            bank.slot() == source.slot && bank.block_id() == Some(source.block_id),
            "wrong recovery source"
        );
        // Source replay requires its scheduler. Recovery executes transactions directly
        // and tracks its own branch from this independently replayed root.
        drop(forks);
        let forks = BankForks::from_root(bank.clone());
        Ok(super::recovery::ApplicationBank::new(bank, forks))
    }

    fn advance(&self, slot: u64) -> Result<()> {
        let opts = ProcessOptions {
            halt_at_slot: Some(slot),
            ..self.options.clone()
        };
        process_blockstore_from_root(
            &self.store,
            &self.forks,
            self.version,
            &self.schedule,
            &opts,
            None,
            None,
            None,
        )?;
        Ok(())
    }
    pub fn restore(&self, head: Block) -> Result<super::recovery::ApplicationBank> {
        ensure!(
            self.store.is_root(head.slot),
            "saved source slot is not rooted"
        );
        ensure!(
            head.slot >= self.anchor.slot,
            "source head precedes registered anchor"
        );
        if self.bank().slot() > head.slot {
            return self.independent_bank(head);
        }
        if self.bank().slot() < head.slot {
            self.advance(head.slot)?;
        }
        let bank = self.bank();
        ensure!(
            bank.slot() == head.slot && bank.block_id() == Some(head.block_id),
            "saved source root mismatch"
        );
        Ok(self.source_bank(bank))
    }
    pub fn read_record(&self, id: Block) -> Result<super::AppliedRecord> {
        super::read_record(&self.store, id)
    }
    pub(super) fn authority_bank(&self, parent: Block) -> Arc<Bank> {
        let forks = self.forks.read().unwrap();
        forks.get(parent.slot)
            .filter(|bank| bank.is_frozen() && bank.block_id() == Some(parent.block_id))
            .unwrap_or_else(|| forks.root_bank())
    }
    pub fn shred_version(&self) -> u16 {
        self.version
    }
    pub fn anchor(&self) -> Block {
        self.anchor
    }
    /// The proof client stages WAN originals as it follows certified records. Execute
    /// the already authenticated prefix when the next proof needs newer native stakes.
    pub fn verify_wan(&self, parent: Block, batch: Batch) -> Result<VerifiedBatch> {
        self.refresh_authority(parent, batch.certificate.slot)?;
        self.verify(parent, batch)
    }
    pub fn refresh_authority(&self, parent: Block, certificate_slot: u64) -> Result<()> {
        let bank = self.bank();
        if bank
            .epoch_stakes_from_slot(certificate_slot)
            .is_none()
            && parent.slot > bank.slot()
        {
            let mut cursor = parent;
            let mut slots = Vec::new();
            while cursor.slot > bank.slot() {
                let meta = self
                    .store
                    .meta(cursor.slot)?
                    .context("missing certified WAN ancestry")?;
                ensure!(
                    self.store
                        .get_double_merkle_root(cursor.slot, BlockLocation::Original)?
                        == Some(cursor.block_id.to_hash()),
                    "wrong certified WAN block"
                );
                slots.push(cursor.slot);
                let slot = meta.parent_slot.context("missing WAN parent")?;
                ensure!(slot < cursor.slot, "invalid WAN ancestry");
                cursor = Block {
                    slot,
                    block_id: meta.parent_block_id.into(),
                };
            }
            ensure!(
                cursor.slot == bank.slot() && Some(cursor.block_id) == bank.block_id(),
                "certified WAN ancestry misses replay root"
            );
            bank.rc.checkpoints.get_or_init(|| Arc::new(ProofReader));
            self.store.set_roots(slots.iter().rev())?;
            self.store.sync_wal()?;
            self.advance(parent.slot)?;
            let tip = self.bank();
            ensure!(
                tip.slot() == parent.slot && tip.block_id() == Some(parent.block_id),
                "WAN authority replay did not reach the certified parent"
            );
        }
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        Ok(self.store.sync_wal()?)
    }

    pub fn verify(&self, parent: Block, batch: Batch) -> Result<VerifiedBatch> {
        batch.verify(parent, &self.bank(), self.version)
    }
    pub(super) fn source_bank(&self, bank: Arc<Bank>) -> super::recovery::ApplicationBank {
        super::recovery::ApplicationBank::new(bank, self.forks.clone())
    }
    pub(super) fn banks(&self) -> solana_runtime::bank_forks::SharableBanks {
        self.forks.read().unwrap().sharable_banks()
    }
    pub fn bank(&self) -> Arc<Bank> {
        self.forks.read().unwrap().root_bank()
    }
    /// Use native insertion's validated effective parent and the SVM's replay offset.
    pub fn replay_components(
        &self,
        parent: Block,
        id: Block,
        shreds: &[Shred],
    ) -> Result<Vec<solana_entry::block_component::BlockComponent>> {
        self.stage(id, shreds)?;
        let meta = self.store.meta(id.slot)?.context("missing verified slot")?;
        ensure!(
            meta.is_full()
                && !self.store.is_dead(id.slot)
                && meta.parent_slot == Some(parent.slot)
                && meta.parent_block_id == parent.block_id.to_hash(),
            "source parent mismatch"
        );
        let forks = self.forks.read().unwrap();
        let start = solana_ledger::blockstore_processor::replay_start_index(
            &forks.root_bank(),
            &meta,
            &forks.migration_status(),
        );
        super::components(
            shreds
                .get(start as usize..)
                .context("invalid replay offset")?,
        )
    }

    pub fn stage(&self, block: Block, shreds: &[Shred]) -> Result<()> {
        if self
            .store
            .get_double_merkle_root(block.slot, BlockLocation::Original)?
            .is_none()
        {
            self.store.insert_shreds(shreds.to_vec(), false)?;
        }
        ensure!(
            self.store
                .get_double_merkle_root(block.slot, BlockLocation::Original)?
                == Some(block.block_id.to_hash()),
            "wrong stored block"
        );
        Ok(())
    }

    pub fn cached_original(&self, block: Block) -> Result<super::stream::Original> {
        super::stream::Original::from_store(&self.store, block)
    }
    pub fn apply(&self, parent: Block, batch: Batch) -> Result<Block> {
        let verified = batch.verify(parent, &self.bank(), self.version)?;
        self.apply_verified(parent, verified)
    }
    pub fn apply_verified(&self, parent: Block, verified: VerifiedBatch) -> Result<Block> {
        let bank = self.bank();
        let mut tip = parent;
        let mut new_slots = Vec::new();
        for (block, shreds) in verified.blocks {
            if block.slot > bank.slot() {
                if new_slots.is_empty() {
                    ensure!(
                        bank.slot() == tip.slot && bank.block_id() == Some(tip.block_id),
                        "execution gap"
                    );
                }
                self.stage(block, &shreds)?;
                let meta = self
                    .store
                    .meta(block.slot)?
                    .context("missing source slot")?;
                ensure!(
                    meta.is_full()
                        && meta.parent_slot == Some(tip.slot)
                        && meta.parent_block_id == tip.block_id.to_hash(),
                    "source parent mismatch"
                );
                new_slots.push(block.slot);
            }
            ensure!(
                self.store
                    .get_double_merkle_root(block.slot, BlockLocation::Original)?
                    == Some(block.block_id.to_hash()),
                "wrong stored primary block"
            );
            tip = block;
        }
        if !new_slots.is_empty() {
            self.store.set_roots(new_slots.iter())?;
            self.store.sync_wal()?;
            self.advance(tip.slot)?;
            let head = self.bank();
            ensure!(
                head.slot() == tip.slot && head.block_id() == Some(tip.block_id),
                "SVM replay failed"
            );
        }
        Ok(tip)
    }
}

// Enables the native checkpoint marker decoder while replaying certified WAN blocks.
// This bank belongs to the proof client and cannot produce blocks or sign votes.
#[derive(Debug)]
struct ProofReader;
impl solana_runtime::checkpoint::CheckpointPolicy for ProofReader {
    fn activation_slot(&self) -> u64 {
        u64::MAX
    }
    fn propose(&self, _: Block) -> Vec<u8> {
        Vec::new()
    }
    fn protect(&self, _: Block) -> bool {
        false
    }
    fn finalized(&self, _: Block) {}
}

#[cfg(test)]
mod epoch_tests {
    use super::*;
    use solana_signer::Signer;

    #[test]
    fn source_leader_is_authenticated_in_the_blocks_epoch() {
        let leader = solana_keypair::Keypair::new();
        let mut genesis = solana_ledger::genesis_utils::create_genesis_config_with_leader(
            100_000_000,
            &leader.pubkey(),
            solana_ledger::genesis_utils::bootstrap_validator_stake_lamports(),
        )
        .genesis_config;
        genesis.epoch_schedule = solana_epoch_schedule::EpochSchedule::custom(32, 32, false);
        let bank = Bank::new_for_tests(&genesis);
        let signed_block = |slot, signer: &solana_keypair::Keypair| {
            let shreds = solana_ledger::shred::Shredder::new(slot, slot - 1, 0, 1)
                .unwrap()
                .make_shreds_from_data_slice(
                    signer,
                    b"source block",
                    true,
                    Hash::default(),
                    0,
                    0,
                    &mut Default::default(),
                )
                .unwrap();
            PrimaryBlock {
                slot,
                shreds: shreds
                    .into_iter()
                    .filter(Shred::is_data)
                    .map(|s| s.payload().as_ref().to_vec())
                    .collect(),
            }
        };
        let parent = Block {
            slot: 31,
            ..Default::default()
        };
        assert_eq!(bank.epoch(), 0);
        assert!(
            signed_block(32, &leader)
                .authenticate(parent, &bank, 1)
                .is_ok()
        );
        assert!(
            signed_block(32, &solana_keypair::Keypair::new())
                .authenticate(parent, &bank, 1)
                .is_err()
        );
        assert!(
            signed_block(96, &leader)
                .authenticate(parent, &bank, 1)
                .is_err()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_pruned_source_bank_without_rewinding_replay() -> Result<()> {
        use solana_ledger::{
            blockstore::create_new_ledger, blockstore_processor::fill_blockstore_slot_with_ticks,
            genesis_utils::bootstrap_validator_stake_lamports,
        };
        let dir = tempfile::tempdir()?;
        let genesis = solana_runtime::genesis_utils::create_genesis_config_with_tower_leader(
            100_000_000,
            &solana_pubkey::Pubkey::new_unique(),
            bootstrap_validator_stake_lamports(),
        );
        let ledger = dir.path().join("genesis");
        let mut last_hash = create_new_ledger(
            &ledger,
            &genesis.genesis_config,
            solana_genesis_utils::MAX_GENESIS_ARCHIVE_UNPACKED_SIZE,
            Default::default(),
        )?;
        let replay = PrimaryReplay::from_genesis(&ledger, &dir.path().join("replay"))?;
        let mut heads = Vec::new();
        for slot in 1..=2 {
            last_hash = fill_blockstore_slot_with_ticks(
                &replay.store,
                genesis.genesis_config.ticks_per_slot,
                slot,
                slot - 1,
                last_hash,
            );
            replay.store.set_roots(std::iter::once(&slot))?;
            replay.advance(slot)?;
            let bank = replay.bank();
            assert_eq!(bank.slot(), slot);
            heads.push((
                Block {
                    slot,
                    block_id: bank.block_id().unwrap(),
                },
                bank.hash(),
            ));
        }
        let (first, hash) = heads[0];
        let historical = replay.restore(first)?;
        assert_eq!(historical.hash(), hash);
        assert_eq!(replay.bank().hash(), heads[1].1);
        // A recovery successor may reuse a slot number already rooted on the source.
        let recipient = solana_pubkey::Pubkey::new_unique();
        let tx = solana_system_transaction::transfer(
            &genesis.mint_keypair,
            &recipient,
            1_000_000,
            historical.last_blockhash(),
        );
        let child =
            crate::checkpoint::execute_send(historical, first.slot + 1, &wincode::serialize(&tx)?)?;
        child.root();
        assert_eq!(child.get_balance(&recipient), 1_000_000);
        assert_eq!(replay.bank().get_balance(&recipient), 0);
        assert!(replay.restore(Block::new_unique(first.slot)).is_err());
        Ok(())
    }
}
