//! Optional WAN proposal and vote policy shared by the forks of one validator.

use {
    crate::bank::Bank,
    agave_votor_messages::consensus_message::Block,
    solana_clock::Slot,
    solana_signature::Signature,
    std::{fmt::Debug, io, sync::Arc, time::Duration},
};

pub const RECOVERY_TRANSACTION_TTL: Duration = Duration::from_secs(120);

/// Implementations resolve the actual block from local ledger data before allowing a signature.
pub trait CheckpointPolicy: Debug + Send + Sync {
    /// First WAN slot governed by this fixed-roster configuration.
    fn activation_slot(&self) -> u64;
    fn propose(&self, parent: Block) -> Vec<u8>;
    fn protect(&self, block: Block) -> bool;
    fn finalized(&self, block: Block);
    /// The finalized WAN slot and the application bank it commits.
    fn recovery_bank(&self) -> Option<(Slot, Arc<Bank>)> {
        None
    }
    fn submit_recovery_transaction(&self, _wire: Vec<u8>) -> io::Result<Signature> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "WAN recovery is inactive",
        ))
    }
    /// Time until a locally replayed checkpoint is eligible on this exact
    /// native parent. A delay can also mark when to recheck the cadence.
    fn checkpoint_delay(&self, _parent: Block) -> Option<Duration> {
        None
    }
    /// Coalesced readiness updates for the leader, independent of vote retries.
    fn proposal_updates(&self) -> crossbeam_channel::Receiver<()> {
        crossbeam_channel::never()
    }
    /// Coalesced notification when new source data is durable.
    fn admission_updates(&self) -> crossbeam_channel::Receiver<()> {
        crossbeam_channel::never()
    }
}

impl Bank {
    /// Native WAN carrier banks carry application transactions inside recovery records.
    pub fn is_checkpoint_carrier(&self) -> bool {
        self.rc
            .checkpoints
            .get()
            .is_some_and(|policy| self.slot() >= policy.activation_slot())
    }
}
