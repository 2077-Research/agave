//! Private-devnet proof publication and independent SVM verification.
use {
    agave_votor_messages::consensus_message::Block,
    anyhow::{Context, Result, ensure},
    solana_core::checkpoint::{self, PrimaryReplay, VerifiedBatch, control, network},
    solana_entry::block_component::BlockComponent,
    solana_signature::Signature,
    solana_transaction::versioned::VersionedTransaction,
    std::{
        env, fs,
        io::{self, Write},
        net::SocketAddr,
        path::{Path, PathBuf},
        thread,
        time::Duration,
    },
};

fn transactions(
    replay: &PrimaryReplay,
    mut parent: Block,
    batch: &VerifiedBatch,
) -> Result<Vec<(u64, Signature)>> {
    let mut out = Vec::new();
    for (id, shreds) in &batch.blocks {
        for component in replay.replay_components(parent, *id, shreds)? {
            if let BlockComponent::EntryBatch(entries) = component {
                for tx in entries.into_iter().flat_map(|e| e.transactions) {
                    if let Some(sig) = tx.signatures.first() {
                        out.push((id.slot, *sig));
                    }
                }
            }
        }
        parent = *id;
    }
    Ok(out)
}
fn applied(
    stage: &str,
    replay: &PrimaryReplay,
    parent: Block,
    batch: checkpoint::Batch,
) -> Result<Block> {
    let checked = replay.verify(parent, batch)?;
    applied_verified(stage, replay, parent, checked)
}
fn applied_verified(
    stage: &str,
    replay: &PrimaryReplay,
    parent: Block,
    checked: VerifiedBatch,
) -> Result<Block> {
    let members = transactions(replay, parent, &checked)?;
    let benchmark = env::var_os("AGAVE_BENCH_BLOCKS").is_some();
    let mut out = io::BufWriter::new(io::stdout().lock());
    if benchmark {
        let tip = checked.blocks.last().context("empty verified batch")?.0;
        writeln!(
            out,
            "VERIFIED {stage} {} {} {}",
            tip.slot,
            tip.block_id,
            monotonic_ns()
        )?;
        let bank = replay.bank();
        for (id, shreds) in &checked.blocks {
            writeln!(
                out,
                "BLOCK {stage} {} {} {} {}",
                id.slot,
                id.block_id,
                shreds.len(),
                bank.max_data_shreds_per_slot_for_slot(id.slot)
            )?;
        }
    }
    for (slot, sig) in &members {
        writeln!(out, "ORDER {stage} {slot} {sig}")?;
    }
    out.flush()?;
    let next = replay.apply_verified(parent, checked)?;
    let bank = replay.bank();
    let successful: Vec<_> = members.into_iter().filter(|(slot, sig)| {
        matches!(bank.get_signature_status_slot(sig), Some((s, Ok(()))) if s == *slot)
    }).collect();
    if benchmark {
        writeln!(
            out,
            "EXECUTED {stage} {} {} {}",
            next.slot,
            next.block_id,
            monotonic_ns()
        )?;
    }
    for (slot, sig) in successful {
        writeln!(out, "EXEC {stage} {slot} {sig}")?;
    }
    out.flush()?;
    Ok(next)
}
// Timestamps are taken on the client before pipe and per-signature logging.
fn monotonic_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is writable and CLOCK_MONOTONIC is a supported Linux clock.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) },
        0
    );
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}
fn watch_order(
    genesis: &Path,
    state: &Path,
    peer: SocketAddr,
    originals: SocketAddr,
) -> Result<()> {
    use solana_runtime::validated_block_finalization::ValidatedBlockFinalizationCert;
    let replay = PrimaryReplay::from_genesis(genesis, state)?;
    let mut head = replay.anchor();
    let mut carrier = head.slot;
    let mut retry_from = None;
    println!("HEAD receipt {}", head.slot);
    loop {
        let (next, cert) = match network::next_certificate(peer, carrier, head.slot) {
            Ok(v) => v,
            Err(e) if e.downcast_ref::<std::io::Error>().is_some() => {
                log::debug!("certificate request after carrier {carrier}, head {}: {e:#}", head.slot);
                thread::sleep(Duration::from_millis(20));
                continue;
            }
            Err(e) => return Err(e),
        };
        let Some(cert) = cert else {
            // Revisit gaps on the next poll, even if this scan reached a later slot.
            carrier = retry_from.take().unwrap_or(next);
            thread::sleep(Duration::from_millis(20));
            continue;
        };
        let received = monotonic_ns();
        replay.refresh_authority(head, cert.slot)?;
        let valid = match ValidatedBlockFinalizationCert::try_from_footer(
            cert.clone(),
            &replay.bank(),
            replay.shred_version(),
        ) {
            Ok(valid) => valid,
            Err(error) => {
                log::debug!("invalid certificate in carrier {next}: {error:?}");
                retry_from.get_or_insert(carrier);
                carrier = next;
                continue;
            }
        };
        let tip = valid.block();
        println!("ARRIVED receipt {} {} {received}", tip.slot, tip.block_id);
        println!(
            "CERT receipt {} {} {}",
            tip.slot,
            tip.block_id,
            monotonic_ns()
        );
        let mut cursor = tip;
        let mut blocks = Vec::new();
        while cursor != head {
            ensure!(
                cursor.slot > head.slot,
                "certificate conflicts with verified prefix"
            );
            let original = loop {
                match checkpoint::stream::fetch(originals, cursor) {
                    Ok(original) => break original,
                    Err(error) => log::debug!("original {cursor:?} for carrier {next}: {error:#}"),
                }
                thread::sleep(Duration::from_millis(20));
            };
            ensure!(
                original.parent.slot < cursor.slot,
                "invalid original ancestry"
            );
            blocks.push(original.data);
            cursor = original.parent;
        }
        blocks.reverse();
        let checked = replay.verify(
            head,
            checkpoint::Batch {
                count: blocks.len().try_into()?,
                blocks,
                certificate: cert,
            },
        )?;
        let members = transactions(&replay, head, &checked)?;
        let when = monotonic_ns();
        println!("VERIFIED receipt {} {} {when}", tip.slot, tip.block_id);
        for (slot, sig) in members {
            println!("RECEIPT receipt {slot} {sig}");
        }
        head = tip;
        // The certificate proves its source prefix. An earlier carrier can
        // still arrive with a certificate for a greater source slot.
        carrier = head.slot;
        retry_from = None;
    }
}
fn main() -> Result<()> {
    agave_logger::setup();
    let a: Vec<_> = env::args().skip(1).collect();
    match a.first().map(String::as_str) {
        Some("watch-order") => {
            ensure!(
                a.len() == 5,
                "watch-order GENESIS STATE CERT_PEER ORIGINAL_PEER"
            );
            watch_order(
                Path::new(&a[1]),
                Path::new(&a[2]),
                a[3].parse()?,
                a[4].parse()?,
            )
        }
        #[cfg(feature = "handover-test")]
        Some("private-proof") => {
            ensure!(
                a.len() == 7,
                "private-proof GENESIS LEDGER VOTES STATE LISTEN SOURCE_SLOT"
            );
            checkpoint::private_proof::serve(
                Path::new(&a[1]),
                Path::new(&a[2]),
                Path::new(&a[3]),
                Path::new(&a[4]),
                a[5].parse()?,
                a[6].parse()?,
            )
        }
        Some("register") => {
            let dir = a.get(1).context("register DIRECTORY [WEIGHT ...]")?;
            // Older launchers generated four equal-weight validators.
            let weights = if a.len() == 2 {
                vec![1; 4]
            } else {
                a[2..]
                    .iter()
                    .map(|w| w.parse())
                    .collect::<Result<Vec<u64>, _>>()?
            };
            control::setup(Path::new(dir), &weights)
        }
        Some("stake-reserve") => {
            println!(
                "{}",
                solana_ledger::genesis_utils::bootstrap_validator_stake_lamports() - 1
            );
            Ok(())
        }
        Some("source") => {
            ensure!(
                a.len() >= 6,
                "source GENESIS LIVE_LEDGER STATE LISTEN K [WAN...]"
            );
            let state = PathBuf::from(&a[3]);
            fs::create_dir_all(&state)?;
            let replay = PrimaryReplay::from_genesis(Path::new(&a[1]), &state.join("anchor"))?;
            let head = replay.anchor();
            drop(replay);
            let ledger = PathBuf::from(&a[2]);
            let proofs = state.join("proofs");
            network::proof_server(a[4].parse()?, proofs.clone())?;
            let k: usize = a[5].parse()?;
            let pair_peers = checkpoint::pair::Peers::configured()?;
            let compact = pair_peers.is_some() || env::var_os("AGAVE_TURBINE_PUBLISH").is_some();
            let receipts = env::var("AGAVE_CERT_LISTEN").ok();
            if let Some(addr) = &receipts {
                network::serve_certificates(
                    addr.parse()?,
                    &ledger,
                    state.join("certificate-reader"),
                )?;
            }
            if compact || receipts.is_some() {
                checkpoint::stream::serve_source(
                    env::var("AGAVE_SOURCE_LISTEN")?.parse()?,
                    &ledger,
                    state.join("source-reader"),
                )?;
            }
            if let Some(peers) = pair_peers {
                if !peers.is_empty() {
                    let ledger = ledger.clone();
                    let secondary = state.join("pair-reader");
                    let events = env::var_os("AGAVE_PAIR_EVENTS").map(PathBuf::from);
                    thread::spawn(move || {
                        if let Err(error) = checkpoint::pair::publish(
                            &ledger, &secondary, peers, events.as_deref(),
                        ) {
                            eprintln!("paired publication failed: {error:#}");
                            std::process::exit(1);
                        }
                    });
                }
            }
            if a.len() > 6 {
                let out = if k == 1 && !compact {
                    proofs.clone()
                } else {
                    state.join("checkpoints")
                };
                if compact && let Ok(listen) = env::var("AGAVE_OFFER_LISTEN") {
                    // Serve archived seals by exact parent, independently of the push cursor.
                    network::proof_server(listen.parse()?, out.clone())?;
                }
                let peers = a[6..]
                    .iter()
                    .map(|host| host.parse())
                    .collect::<Result<Vec<_>, _>>()?;
                if !compact {
                    for peer in &peers {
                        network::push(*peer, out.clone(), head);
                    }
                }
                if k != 1 || compact {
                    let ledger = ledger.clone();
                    thread::spawn(move || {
                        let events = env::var_os("AGAVE_CHECKPOINT_EVENTS").map(PathBuf::from);
                        let result = if compact {
                            network::publish_checkpoints(
                                &ledger,
                                &out,
                                head,
                                k,
                                events.as_deref(),
                                peers,
                            )
                        } else {
                            network::publish(&ledger, &out, head, k, false)
                        };
                        if let Err(e) = result {
                            eprintln!("checkpoint publication failed: {e:#}");
                            std::process::exit(1);
                        }
                    });
                }
            }
            network::publish(&ledger, &proofs, head, 1, false)
        }
        Some("watch") => {
            ensure!(
                a.len() == 5 || a.len() == 6 || a.len() == 7,
                "watch GENESIS STATE PEER STAGE [WAN_GENESIS [COMMITTEE]]"
            );
            let state = Path::new(&a[2]);
            fs::create_dir_all(state)?;
            let local = PrimaryReplay::from_genesis(Path::new(&a[1]), &state.join("source"))?;
            let peer: SocketAddr = a[3].parse()?;
            let stage = &a[4];
            let wan = a
                .get(5)
                .map(|g| PrimaryReplay::from_genesis(Path::new(g), &state.join("wan")))
                .transpose()?;
            let committee = a
                .get(6)
                .map(|dir| control::Committee::open(Path::new(dir)))
                .transpose()?;
            let mut app = local.anchor();
            let mut head = wan.as_ref().map_or(app, PrimaryReplay::anchor);
            let mut progress = checkpoint::progress::Progress::new(head, app);
            let mut recovered: Option<checkpoint::recovery::ApplicationBank> = None;
            if let Some(mut saved) = checkpoint::progress::Progress::load(state)? {
                ensure!(
                    saved.native_anchor == head,
                    "different registered proof committee"
                );
                let bank = saved.restore(state, &local, committee.as_ref(), |id| {
                    wan.as_ref()
                        .context("missing registered WAN genesis")?
                        .read_record(id)
                })?;
                head = saved.native;
                app = saved.application;
                if saved.recovering {
                    println!(
                        "RECOVERED {} {} {}",
                        app.slot,
                        app.block_id,
                        bank.last_blockhash()
                    );
                    recovered = Some(bank);
                }
                println!("HEAD {stage} {}", head.slot);
                progress = saved;
            }
            loop {
                let batch = match network::fetch(peer, head) {
                    Ok(Some(b)) => b,
                    Ok(None) => {
                        thread::sleep(Duration::from_millis(50));
                        continue;
                    }
                    Err(e) if e.downcast_ref::<std::io::Error>().is_some() => {
                        thread::sleep(Duration::from_millis(100));
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                if let Some(wan) = &wan {
                    let checked = wan.verify_wan(head, batch)?;
                    for (id, shreds) in checked.blocks {
                        let components = wan.replay_components(head, id, &shreds)?;
                        let r = checkpoint::parse_record(head, components)?;
                        head = id;
                        #[cfg(feature = "handover-test")]
                        if env::var_os("AGAVE_TEST_NATIVE_HEADS").is_some() {
                            println!("NATIVE {} {}", id.slot, id.block_id);
                        }
                        if let Some((kind, boundary, data)) = r.effect {
                            ensure!(
                                boundary == checkpoint::key(app) && r.record.batch.is_none(),
                                "invalid authority boundary"
                            );
                            if kind == control::ENTER {
                                ensure!(recovered.is_none());
                                let committee = committee
                                    .as_ref()
                                    .context("missing registered recovery committee")?;
                                committee.verify(&boundary, &data)?;
                                progress.enter_recovery(committee);
                                let timing = env::var_os("AGAVE_BENCH_RECOVERY").is_some();
                                if timing {
                                    println!(
                                        "AUTHORITY_VERIFIED {} {} {}",
                                        app.slot,
                                        app.block_id,
                                        monotonic_ns()
                                    );
                                }
                                let bank = local.independent_bank(app)?;
                                if timing {
                                    println!(
                                        "RECOVERY_READY {} {} {}",
                                        app.slot,
                                        app.block_id,
                                        monotonic_ns()
                                    );
                                }
                                println!(
                                    "TAKEOVER {} {} {}",
                                    app.slot,
                                    app.block_id,
                                    bank.last_blockhash()
                                );
                                recovered = Some(bank);
                            } else {
                                ensure!(kind == control::SUCCESSOR);
                                let parent = app;
                                app = checkpoint::successor(app, id)?;
                                let parent_bank =
                                    recovered.take().context("successor before takeover")?;
                                let mut members = Vec::new();
                                for wire in checkpoint::recovery::transactions(&data)? {
                                    let tx: VersionedTransaction =
                                        wincode::deserialize_exact(wire)?;
                                    members.push(
                                        *tx.signatures
                                            .first()
                                            .context("missing recovery signature")?,
                                    );
                                }
                                for sig in &members {
                                    println!("ORDER {stage} {} {sig}", app.slot);
                                }
                                let bank = checkpoint::execute_send(parent_bank, app.slot, &data)?;
                                for sig in members {
                                    let (slot, status) = bank
                                        .get_signature_status_slot(&sig)
                                        .context("missing recovery result")?;
                                    ensure!(slot == app.slot, "wrong recovery execution slot");
                                    match status {
                                        Ok(()) => println!("EXEC {stage} {slot} {sig}"),
                                        Err(error) => {
                                            println!("EXEC_ERROR {stage} {slot} {sig} {error:?}")
                                        }
                                    }
                                }
                                checkpoint::progress::Progress::retain_send(
                                    state, app, parent, &data,
                                )?;
                                bank.root();
                                println!(
                                    "RECOVERED {} {} {}",
                                    app.slot,
                                    app.block_id,
                                    bank.last_blockhash()
                                );
                                recovered = Some(bank);
                            }
                        } else if let Some(raw) = r.record.batch {
                            ensure!(recovered.is_none());
                            if let Some(seal) = checkpoint::stream::Seal::decode(&raw)? {
                                let peers: Vec<SocketAddr> = env::var("AGAVE_SOURCE_PEERS")?
                                    .split(',')
                                    .map(str::parse)
                                    .collect::<Result<_, _>>()?;
                                ensure!(!peers.is_empty(), "no source repair peers configured");
                                let count = seal.count;
                                let verified = seal.verify(app, &local, |id| {
                                    loop {
                                        for peer in &peers {
                                            if let Ok(original) =
                                                checkpoint::stream::fetch(*peer, id)
                                            {
                                                return Ok(original);
                                            }
                                        }
                                        thread::sleep(Duration::from_millis(20));
                                    }
                                })?;
                                if let Some(file) = env::var_os("AGAVE_STREAM_DUMP")
                                    && !Path::new(&file).exists()
                                {
                                    fs::write(file, &raw)?;
                                    for (id, _) in &verified.blocks {
                                        println!("SOURCE {} {}", id.slot, id.block_id);
                                    }
                                }
                                println!("COMPACT {count} {} {}", raw.len(), id.slot);
                                app = applied_verified(stage, &local, app, verified)?;
                            } else {
                                app =
                                    applied(stage, &local, app, wincode::deserialize_exact(&raw)?)?;
                            }
                        }
                    }
                } else {
                    head = applied(stage, &local, head, batch)?;
                    app = head;
                }
                if let Some(wan) = &wan {
                    wan.sync()?;
                }
                progress.native = head;
                progress.application = app;
                let source = local.bank();
                progress.source = Block {
                    slot: source.slot(),
                    block_id: source.block_id().context("missing verified source ID")?,
                };
                progress.save(state)?;
                println!("HEAD {stage} {}", head.slot);
            }
        }
        _ => anyhow::bail!("expected register, source or watch"),
    }
}
