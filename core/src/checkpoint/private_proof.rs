//! Devnet-only collector for a finality proof assembled from delayed native votes.
use {
    super::{Batch, PrimaryBlock, PrimaryReplay, network, read_record, stream::Seal},
    agave_votor::{aggregate_accumulator::AggregateAccumulator, voting_service::VoteShare},
    agave_votor_messages::{
        certificate::{CertSignature, CertificateType},
        consensus_message::{Block, VoteMessage},
        vote::Vote,
    },
    anyhow::{Context, Result, ensure},
    solana_bls_signatures::{SignatureCompressed, signature::AsSignatureAffine},
    solana_entry::block_component::{BlockFinalizationCert, VotesAggregate},
    solana_runtime::{bank::Bank, validated_block_finalization::ValidatedBlockFinalizationCert},
    std::{collections::BTreeMap, fs, net::SocketAddr, path::Path, thread, time::Duration},
};

fn aggregate<'a>(
    bank: &Bank,
    kind: CertificateType,
    vote: Vote,
    shares: &[VoteShare],
) -> Result<Option<VotesAggregate>> {
    let ranks = bank
        .epoch_stakes_from_slot(vote.slot())
        .context("missing vote epoch")?
        .bls_pubkey_to_rank_map();
    let mut accumulator = AggregateAccumulator::new(ranks.len());
    for share in shares
        .iter()
        .filter(|share| share.block_id.as_ref() == vote.block_id())
    {
        let stake = ranks
            .get_pubkey_stake_entry(usize::from(share.rank))
            .context("private vote has an unregistered rank")?
            .stake;
        accumulator.add_own_vote_message(&VoteMessage {
            vote,
            signature: SignatureCompressed(share.signature).try_as_affine()?,
            rank: share.rank,
            stake,
        })?;
    }
    Ok(accumulator
        .try_build_base2_cert(kind, ranks.total_stake())?
        .map(|cert| {
            VotesAggregate::from_cert_signature(CertSignature {
                signature: cert.signature,
                bitmap: cert.bitmap,
            })
        }))
}

pub fn serve(
    genesis: &Path,
    ledger: &Path,
    votes: &Path,
    state: &Path,
    listen: SocketAddr,
    source_slot: u64,
) -> Result<()> {
    ensure!(
        listen.ip().is_loopback(),
        "the private proof fixture requires loopback"
    );
    fs::create_dir_all(state)?;
    let replay = PrimaryReplay::from_genesis(genesis, &state.join("anchor"))?;
    let anchor = replay.anchor();
    let bank = replay.bank();
    let mut store = network::live_ledger(ledger, state.join("reader"))?;
    loop {
        store.catch_up_with_primary()?;
        let mut slots = BTreeMap::<u64, Vec<VoteShare>>::new();
        for entry in fs::read_dir(votes)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "vote") {
                let share: VoteShare = wincode::deserialize_exact(&fs::read(path)?)?;
                slots.entry(share.slot).or_default().push(share);
            }
        }
        for (slot, shares) in slots {
            let Some(final_aggregate) = aggregate(
                &bank,
                CertificateType::Finalize(slot),
                Vote::new_finalization_vote(slot),
                &shares,
            )?
            else {
                continue;
            };
            let Some(block_id) = shares.iter().find_map(|share| share.block_id) else {
                continue;
            };
            ensure!(
                shares
                    .iter()
                    .filter_map(|share| share.block_id)
                    .all(|id| id == block_id),
                "the private proof fixture requires a single block per WAN slot"
            );
            let block = Block { slot, block_id };
            let Ok(record) = read_record(&store, block) else {
                continue;
            };
            let Some(seal) = record
                .record
                .batch
                .as_deref()
                .map(Seal::decode)
                .transpose()?
                .flatten()
            else {
                continue;
            };
            if seal.last.slot < source_slot {
                continue;
            }
            let Some(notar_aggregate) = aggregate(
                &bank,
                CertificateType::Notarize(block),
                Vote::new_notarization_vote(block),
                &shares,
            )?
            else {
                continue;
            };
            let certificate = BlockFinalizationCert {
                slot,
                block_id,
                final_aggregate,
                notar_aggregate: Some(notar_aggregate),
            };
            ValidatedBlockFinalizationCert::try_from_footer(
                certificate.clone(),
                &bank,
                replay.shred_version(),
            )?;
            let blocks = network::blocks(&store, anchor, &certificate)?
                .into_iter()
                .map(|id| PrimaryBlock::read(&store, id.slot))
                .collect::<Result<Vec<_>>>()?;
            let proof = Batch {
                count: u32::try_from(blocks.len())?,
                blocks,
                certificate,
            };
            fs::write(
                state.join(format!("{}-{}", anchor.slot, anchor.block_id)),
                wincode::serialize(&proof)?,
            )?;
            network::proof_server(listen, state.to_path_buf())?;
            println!(
                "PRIVATE {} {} {} {} {} {}",
                block.slot,
                block.block_id,
                seal.last.slot,
                seal.last.block_id,
                anchor.slot,
                anchor.block_id
            );
            loop {
                thread::park();
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
}
