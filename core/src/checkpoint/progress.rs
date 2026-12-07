//! Crash-consistent cursor for a verified WAN root and its application bank.
use {
    super::{AppliedRecord, PrimaryReplay, control, execute_send, key},
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    solana_runtime::slot_params::DEFAULT_MAX_ENTRY_BYTES_PER_SLOT,
    std::{
        fs::{self, File},
        io::{Read, Write},
        path::Path,
    },
    wincode::{SchemaRead, SchemaWrite},
};

// The legacy slot regime has the largest recovery byte budget. The saved
// tuple adds a 40-byte parent ID and an eight-byte Wincode sequence length.
const MAX_SEND_BYTES: usize = DEFAULT_MAX_ENTRY_BYTES_PER_SLOT as usize;
const MAX_SEND_FILE_BYTES: usize = MAX_SEND_BYTES + 48;

#[derive(Clone, Copy, Debug, SchemaRead, SchemaWrite)]
pub struct Progress {
    pub native: Block,
    pub native_anchor: Block,
    pub source: Block,
    pub application: Block,
    pub recovering: bool,
    pub(super) source_anchor: Block,
    // Recovery cursors append the committee fingerprint to the original cursor format.
    #[wincode(skip)]
    committee: Option<[u8; 32]>,
}

impl Progress {
    pub fn new(native: Block, source_anchor: Block) -> Self {
        Self {
            native,
            native_anchor: native,
            source: source_anchor,
            application: source_anchor,
            recovering: false,
            source_anchor,
            committee: None,
        }
    }
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        match fs::read(dir.join("verified-head")) {
            Ok(bytes) => {
                let mut remaining = bytes.as_slice();
                let mut cursor: Self = wincode::deserialize_from(&mut remaining)?;
                if !remaining.is_empty() {
                    ensure!(cursor.recovering, "unexpected saved recovery committee");
                    cursor.committee = Some(
                        remaining
                            .try_into()
                            .context("invalid saved recovery committee")?,
                    );
                }
                Ok(Some(cursor))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    pub fn enter_recovery(&mut self, committee: &control::Committee) {
        self.recovering = true;
        self.committee = Some(committee.id);
    }
    pub fn save(&self, dir: &Path) -> Result<()> {
        let bytes = if self.recovering {
            let id = self.committee.context("missing saved recovery committee")?;
            wincode::serialize(&(self, id))?
        } else {
            wincode::serialize(self)?
        };
        save(dir, "verified-head", &bytes)
    }
    pub fn retain_send(dir: &Path, child: Block, parent: Block, wire: &[u8]) -> Result<()> {
        ensure!(
            parent.slot.checked_add(1) == Some(child.slot),
            "wrong saved successor height"
        );
        ensure!(
            wire.len() <= MAX_SEND_BYTES,
            "oversized saved recovery block"
        );
        save(
            dir,
            &format!("send-{}-{}", child.slot, child.block_id),
            &wincode::serialize(&(parent, wire))?,
        )
    }
    pub(super) fn read_send(dir: &Path, child: Block) -> Result<(Block, Vec<u8>)> {
        let file = File::open(dir.join(format!("send-{}-{}", child.slot, child.block_id)))
            .context("missing finalized recovery block")?;
        let mut raw = Vec::new();
        file.take((MAX_SEND_FILE_BYTES + 1) as u64)
            .read_to_end(&mut raw)?;
        ensure!(
            raw.len() <= MAX_SEND_FILE_BYTES,
            "oversized saved recovery block"
        );
        let config = wincode::config::Configuration::default()
            .with_preallocation_size_limit::<MAX_SEND_BYTES>();
        let (parent, wire): (Block, Vec<u8>) = wincode::config::deserialize_exact(&raw, config)?;
        ensure!(
            parent.slot.checked_add(1) == Some(child.slot),
            "invalid saved successor height"
        );
        Ok((parent, wire))
    }
    fn verify_committee(
        &self,
        committee: &control::Committee,
        mut read_record: impl FnMut(Block) -> Result<AppliedRecord>,
    ) -> Result<()> {
        if let Some(id) = self.committee {
            ensure!(
                id == committee.id,
                "different registered recovery committee"
            );
            return Ok(());
        }
        // Older cursors only recorded the takeover flag. Authenticate the original
        // ENTER on this finalized WAN branch before trusting the recovered bank.
        let mut id = self.native;
        loop {
            ensure!(id.slot > self.native_anchor.slot, "missing saved takeover");
            let record = read_record(id).context("cannot read saved takeover ancestry")?;
            ensure!(
                record.record.parent.slot < id.slot,
                "invalid saved WAN ancestry"
            );
            ensure!(record.record.batch.is_none(), "missing saved takeover");
            if let Some((control::ENTER, boundary, certificate)) = record.effect {
                ensure!(
                    boundary == key(self.source),
                    "wrong saved takeover boundary"
                );
                return committee.verify(&boundary, &certificate);
            }
            id = record.record.parent;
        }
    }
    pub fn restore(
        &mut self,
        dir: &Path,
        replay: &PrimaryReplay,
        committee: Option<&control::Committee>,
        read_record: impl FnMut(Block) -> Result<AppliedRecord>,
    ) -> Result<super::recovery::ApplicationBank> {
        ensure!(
            self.source_anchor == replay.anchor(),
            "wrong registered source genesis"
        );
        ensure!(
            self.recovering || self.application == self.source,
            "invalid saved application head"
        );
        let mut upgrade = None;
        if self.recovering {
            let committee = committee.context("missing registered recovery committee")?;
            self.verify_committee(committee, read_record)?;
            if self.committee.is_none() {
                upgrade = Some(committee);
            }
        }
        let source_bank = replay.restore(self.source)?;
        let mut bank = if self.recovering {
            replay.independent_bank(self.source)?
        } else {
            source_bank
        };
        let mut cursor = self.application;
        let mut sends = Vec::new();
        while cursor != self.source {
            ensure!(
                cursor.slot > self.source.slot,
                "saved recovery chain misses source"
            );
            let (parent, wire) = Self::read_send(dir, cursor)?;
            sends.push((cursor.slot, wire));
            cursor = parent;
        }
        for (slot, wire) in sends.into_iter().rev() {
            bank = execute_send(bank, slot, &wire)?;
            bank.root();
        }
        if let Some(committee) = upgrade {
            self.enter_recovery(committee);
            self.save(dir)?;
        }
        Ok(bank)
    }
}

fn save(dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(dir.join(name))?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_recovery_block_round_trips_above_default_wincode_limit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let parent = Block::default();
        let child = Block { slot: 1, ..parent };
        for size in [4 * 1024 * 1024 + 1, MAX_SEND_BYTES] {
            let wire = vec![0x55; size];
            Progress::retain_send(dir.path(), child, parent, &wire)?;
            assert_eq!(Progress::read_send(dir.path(), child)?, (parent, wire));
        }
        Ok(())
    }
}
