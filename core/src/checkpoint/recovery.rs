//! Native transactions in a WAN application successor.
use {
    agave_transaction_view::transaction_view::UnsanitizedTransactionView,
    anyhow::{Context, Result, ensure},
    solana_cost_model::cost_model::CostModel,
    solana_runtime::{
        bank::Bank, bank_forks::BankForks, installed_scheduler_pool::BankWithScheduler,
        transaction_execution::check_block_cost_limits,
    },
    solana_signature::Signature,
    solana_svm::{
        transaction_processing_result::ProcessedTransaction,
        transaction_processor::ExecutionRecordingConfig,
    },
    solana_svm_transaction::svm_transaction::SVMStaticTransaction,
    solana_transaction::TransactionVerificationMode,
    std::{
        ops::Deref,
        sync::{Arc, RwLock},
    },
};

/// A signed native transaction cannot start with a zero signature count. Preserve the
/// existing single-transaction representation, including its deterministic tick hash.
pub fn transactions(bytes: &[u8]) -> Result<Vec<&[u8]>> {
    ensure!(!bytes.is_empty(), "empty recovery block");
    let Some(mut rest) = bytes.strip_prefix(&[0]) else {
        return Ok(vec![bytes]);
    };
    let mut result = Vec::new();
    while !rest.is_empty() {
        let (length, tail) = rest
            .split_first_chunk::<4>()
            .context("truncated transaction length")?;
        let size = u32::from_le_bytes(*length) as usize;
        let (tx, tail) = tail
            .split_at_checked(size)
            .context("truncated transaction")?;
        // Check the native frame before allocating a reference per transaction.
        UnsanitizedTransactionView::try_new_unsanitized(tx)
            .map_err(|e| anyhow::anyhow!("invalid transaction: {e:?}"))?;
        result.push(tx);
        rest = tail;
    }
    ensure!(result.len() >= 2, "noncanonical recovery batch");
    Ok(result)
}

pub(super) fn check_input(
    bank: &Bank,
    bytes: &[u8],
    mode: TransactionVerificationMode,
) -> Result<Signature> {
    let view = UnsanitizedTransactionView::try_new_unsanitized(bytes)
        .map_err(|e| anyhow::anyhow!("invalid wire transaction: {e:?}"))?;
    let tx = bank.verify_transaction(view, mode)?;
    let (checks, _) = bank.check_transactions_external::<_>(
        std::slice::from_ref(&tx),
        &[Ok(())],
        bank.max_processing_age(),
        false,
        &mut Default::default(),
    );
    checks.into_iter().next().unwrap()?;
    Ok(*tx.signature())
}

fn apply(bank: &Bank, bytes: &[u8]) -> Result<()> {
    let view = UnsanitizedTransactionView::try_new_unsanitized(bytes)
        .map_err(|e| anyhow::anyhow!("invalid wire transaction: {e:?}"))?;
    let tx = bank.verify_transaction(view, TransactionVerificationMode::FullVerification)?;
    let batch = bank.prepare_locked_batch_from_single_tx(&tx);
    bank.load_execute_and_commit_transactions_with_pre_commit_callback(
        &batch,
        ExecutionRecordingConfig::new_single_setting(false),
        &mut Default::default(),
        None,
        |results| {
            let result = results[0].as_ref().map_err(Clone::clone)?;
            if let ProcessedTransaction::NoOp(noop) = result {
                return Err(noop.validation_error.clone());
            }
            let cost = CostModel::calculate_cost_for_executed_transaction(
                &tx,
                result.executed_units(),
                result.loaded_accounts_data_size(),
                &bank.feature_set,
            );
            check_block_cost_limits(
                &mut bank.write_cost_tracker().unwrap(),
                &tx,
                cost.tracked_cost(),
            )
        },
    )?;
    Ok(())
}

/// The SVM program cache looks up deployment slots through a weak reference to
/// BankForks. Keep this branch's graph live for every speculative descendant.
#[derive(Clone)]
pub struct ApplicationBank {
    bank: Arc<Bank>,
    forks: Arc<RwLock<BankForks>>,
}

impl ApplicationBank {
    pub(super) fn new(bank: Arc<Bank>, forks: Arc<RwLock<BankForks>>) -> Self {
        Self { bank, forks }
    }

    pub(super) fn bank(&self) -> Arc<Bank> {
        self.bank.clone()
    }

    #[cfg(test)]
    pub(super) fn isolated(bank: Bank) -> Self {
        let forks = BankForks::new_rw_arc(bank);
        let bank = forks.read().unwrap().root_bank();
        Self::new(bank, forks)
    }

    fn child(self, slot: u64) -> Result<Self> {
        ensure!(
            self.slot().checked_add(1) == Some(slot),
            "wrong application height"
        );
        let leader = self.leader().clone();
        let bank = Bank::new_from_parent(self.bank, leader, slot);
        let bank = self
            .forks
            .write()
            .unwrap()
            .insert(bank)
            .clone_without_scheduler();
        Ok(Self::new(bank, self.forks))
    }

    pub fn root(&self) {
        if self.forks.read().unwrap().root() < self.slot() {
            self.forks
                .write()
                .unwrap()
                .set_root(self.slot(), None, None);
        }
    }
}

impl Deref for ApplicationBank {
    type Target = Bank;
    fn deref(&self) -> &Bank {
        &self.bank
    }
}
fn finish(bank: &Bank, wire: &[u8]) {
    let tick = solana_sha256_hasher::hashv(&[
        b"agave-collision/recovery-tick/v1",
        bank.last_blockhash().as_ref(),
        &bank.slot().to_le_bytes(),
        wire,
    ]);
    bank.set_tick_height(bank.max_tick_height() - 1);
    bank.register_tick(&tick, &BankWithScheduler::no_scheduler_available());
    bank.freeze();
}

pub(super) struct Proposal {
    pub wire: Vec<u8>,
    pub bank: ApplicationBank,
}

pub(super) enum Build {
    Ready(Proposal),
    Empty(Vec<usize>),
}

pub(super) fn build<'a>(
    parent: ApplicationBank,
    inputs: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Build> {
    let slot = parent
        .slot()
        .checked_add(1)
        .context("application height overflow")?;
    let bank = parent.child(slot)?;
    let mut included = Vec::new();
    let mut rejected = Vec::new();
    let mut size = 1;
    for (index, bytes) in inputs.into_iter().enumerate() {
        let next = size + 4 + bytes.len();
        if next as u64 > bank.max_entry_bytes_per_slot() {
            continue;
        }
        if apply(&bank, bytes).is_ok() {
            size = next;
            included.push(bytes);
        } else if included.is_empty() {
            rejected.push(index);
        }
    }
    let wire = match included.as_slice() {
        [] => return Ok(Build::Empty(rejected)),
        [single] => single.to_vec(),
        _ => {
            let mut wire = Vec::with_capacity(size);
            wire.push(0);
            for tx in included {
                wire.extend_from_slice(&u32::try_from(tx.len())?.to_le_bytes());
                wire.extend_from_slice(tx);
            }
            wire
        }
    };
    finish(&bank, &wire);
    Ok(Build::Ready(Proposal { wire, bank }))
}

pub fn execute(parent: ApplicationBank, slot: u64, bytes: &[u8]) -> Result<ApplicationBank> {
    let bank = parent.child(slot)?;
    ensure!(
        bytes.len() as u64 <= bank.max_entry_bytes_per_slot(),
        "recovery block exceeds native byte limit"
    );
    for tx in transactions(bytes)? {
        apply(&bank, tx)?;
    }
    finish(&bank, bytes);
    Ok(bank)
}
