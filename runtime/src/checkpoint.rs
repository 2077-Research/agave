//! Optional WAN proposal and vote policy shared by the forks of one validator.

use {
    agave_votor_messages::consensus_message::Block,
    std::{fmt::Debug, time::Duration},
};

/// Implementations resolve the actual block from local ledger data before allowing a signature.
pub trait CheckpointPolicy: Debug + Send + Sync {
    /// First WAN slot governed by this fixed-roster configuration.
    fn activation_slot(&self) -> u64;
    fn propose(&self, parent: Block) -> Vec<u8>;
    fn protect(&self, block: Block) -> bool;
    fn finalized(&self, block: Block);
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
