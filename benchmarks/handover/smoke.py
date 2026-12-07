"""Run the same Agave host commands on loopback and retain their logs."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import shutil
import signal
import sys
import time
import tempfile

import base58

from cluster import HERE, add_profile_options, address, resolve_profile, setup
from standalone import rpc


def application_head(cursor):
    # The verified-head file starts with four wincode Blocks: native root,
    # native anchor, source head and application head. Each is a u64 and a hash.
    block_size = 8 + 32
    start = 3 * block_size
    if len(cursor) < start + block_size:
        raise ValueError("incomplete verified-head file")
    slot = int.from_bytes(cursor[start:start + 8], "little")
    digest = base58.b58encode(cursor[start + 8:start + block_size]).decode()
    return slot, digest


def wan_heads(directory):
    heads = {}
    for file in sorted(directory.glob("wan/*/custody/verified-head")):
        cursor = file.read_bytes()
        slot, digest = application_head(cursor)
        heads[file.parents[1].name] = {"native_slot": int.from_bytes(cursor[:8], "little"),
                                     "application_slot": slot, "application_id": digest}
    return heads


async def snapshot_private(directory, proof):
    heads = wan_heads(directory)
    peers = json.loads((directory/"client/peers.json").read_text())["wan"]
    roots = await asyncio.gather(*(asyncio.to_thread(rpc, "http://"+address(peer,4), "getSlot",
                                                    [{"commitment":"finalized"}]) for peer in peers))
    if len(heads) != len(peers):
        raise RuntimeError("each WAN voter must start from an observed hard prefix")
    for i, root in enumerate(roots):
        head = heads[str(i)]
        head["rpc_finalized_slot"] = root
        if (max(root, head["native_slot"]) >= proof["native_slot"]
            or head["application_slot"] >= proof["funding_slot"]):
            raise RuntimeError(f"WAN voter {i} already finalized the private checkpoint or newer history: {head}")
    return heads


async def wait_ready(directory, proof):
    from turbine_smoke import events

    target = proof["application_slot"], proof["application_id"]
    logs = {node.name: node / "validator.log" for node in (directory / "wan").iterdir()}
    ready = {}
    async with asyncio.timeout(20):
        while logs:
            for voter, log in list(logs.items()):
                if not log.exists():
                    continue
                for row in events(log):
                    if row["event"] == "ready" and row["block"] == target:
                        ready[voter] = row["time"]
                        del logs[voter]
                        break
            if logs:
                await asyncio.sleep(.05)
    return ready


def voter_clocks(directory):
    clocks = {}
    for voter in sorted(directory.glob("wan/*")):
        ballots = voter/"control/ballots"
        clocks[voter.name] = {clock.stem: clock.read_text().split()
                             for clock in sorted(ballots.glob("*.time"))}
    return clocks


def egress_summary(output):
    totals = {}
    dropped = 0
    for log in sorted(output.glob("primary-*-*.log")) + sorted(output.glob("wan-*-*.log")):
        with log.open(errors="replace") as lines:
            for line in lines:
                if line.startswith("SOURCE_BYTES "):
                    _, kind, size, depth = line.split()
                    row = totals.setdefault(kind, {"bytes": 0, "max_in_flight_or_queued": 0})
                    row["bytes"] += int(size)
                    row["max_in_flight_or_queued"] = max(row["max_in_flight_or_queued"], int(depth))
                elif line.startswith("TURBINE ") and line.split()[2] == "pair-dropped":
                    dropped += 1
    (output/"egress.json").write_text(json.dumps(dict(payload_by_path=totals, paired_drops=dropped), indent=2)+"\n")


def verify_active_stall(directory, output):
    from turbine_smoke import events

    clocks = voter_clocks(directory)
    (output/"voter-clocks.json").write_text(json.dumps(clocks, indent=2)+"\n")
    gaps = {}
    for voter, stamps in clocks.items():
        if any(name.startswith("authority-") for name in stamps):
            raise RuntimeError(f"WAN voter {voter} applied takeover with the primary active")
        rows = events(directory/"wan"/voter/"validator.log")
        advances = sorted(r["time"] for r in rows if r["event"] == "checkpoint-applied")
        if len(advances) < 2:
            raise RuntimeError(f"WAN voter {voter} saw fewer than two hard checkpoints")
        gaps[voter] = dict(advances=len(advances), max_gap_s=max(b-a for a, b in zip(advances, advances[1:]))/1e9)
    (output/"hard-progress.json").write_text(json.dumps(gaps, indent=2)+"\n")


async def partial_offer(directory, after):
    """Sample a cutoff while a trailing LAN checkpoint is still being distributed."""
    from contextlib import ExitStack

    offers = {}
    with ExitStack() as stack:
        logs = {log.parent.name: stack.enter_context(log.open(errors="replace"))
                for log in sorted(directory.glob("wan/*/validator.log"))}
        async with asyncio.timeout(10):
            while True:
                for voter, stream in logs.items():
                    while True:
                        offset = stream.tell()
                        line = stream.readline()
                        if not line.endswith("\n"):
                            stream.seek(offset)
                            break
                        if not line.startswith("TURBINE "):
                            continue
                        _, stamp, event, slot, block_id, *_ = line.split()
                        if event == "offered" and int(slot) > after:
                            offers.setdefault((int(slot), block_id), {}).setdefault(voter, int(stamp))
                for (slot, block_id), observed in sorted(offers.items()):
                    if len(observed) < len(logs):
                        return dict(slot=slot, block_id=block_id, offered_unix_ns=observed)
                await asyncio.sleep(.005)


async def cut_schedule(directory):
    nodes = sorted((directory / "wan").glob("*/node.json"))
    specs = [json.loads(node.read_text()) for node in nodes]
    url = "http://" + address(specs[0]["peer"], 4)
    slot = await asyncio.to_thread(rpc, url, "getSlot", [{"commitment": "processed"}])
    leaders = await asyncio.to_thread(rpc, url, "getSlotLeaders", [slot + 1, 128])
    indices = {spec["stream_key"]: i for i, spec in enumerate(specs)}
    return {slot + 1 + i: indices[leader] for i, leader in enumerate(leaders)}


def verify_offer_repair(directory, proof, origin, cut):
    from turbine_smoke import events

    target = (proof["trailing_offer"]["slot"], proof["trailing_offer"]["block_id"])
    schedule = proof["cut_schedule"]
    last = min(slot for slot, leader in schedule.items() if leader == origin)
    repaired = set()
    carriers = set()
    for log in sorted(directory.glob("wan/*/validator.log")):
        voter = int(log.parent.name)
        for row in events(log):
            if row["block"] != target or row["time"] < cut:
                continue
            if row["event"] == "offer-repaired":
                repaired.add(voter)
            if row["event"] == "checkpoint-applied":
                carriers.add(row["related"])
    if len(carriers) != 1:
        raise RuntimeError(f"expected exactly one hard carrier of the trailing offer, saw {carriers}")
    carrier, block_id = carriers.pop()
    leader = schedule.get(carrier)
    if leader is None or leader == origin or carrier >= last or leader not in repaired:
        raise RuntimeError(f"carrier {carrier} did not use repaired offer before voter {origin}'s next slot {last}")
    result = dict(carrier_slot=carrier, carrier_id=block_id, leader=leader, origin_next_slot=last)
    log = directory/"wan"/str(leader)/"validator.log"
    rows = [row for row in events(log) if row["block"] == target and row["time"] >= cut]
    ready = min((row["time"] for row in rows if row["event"] == "ready"), default=None)
    if ready is None:
        return result
    for line in log.read_text(errors="replace").splitlines():
        if not line.startswith("WAN_EARLY_CLOSE "):
            continue
        _, slot, parent, parent_id, deadline = line.split()
        if int(slot) != carrier:
            continue
        proposal = min((row["time"] for row in rows if row["event"] == "checkpoint-proposed"
                        and row["related"] == (int(parent), parent_id)
                        and ready <= row["time"] < int(deadline)), default=None)
        if proposal is not None:
            result["proposed_before_timeout"] = True
            result["proposal_lead_ms"] = (int(deadline) - proposal) / 1e6
            break
    return result


def verify_before_slot(output):
    from turbine_smoke import events

    for log in sorted(output.glob("wan-*-validator.log")):
        rows = events(log)
        for line in log.read_text(errors="replace").splitlines():
            if not line.startswith("WAN_BEFORE_SLOT "):
                continue
            _, slot, parent_slot, parent_id, starts = line.split()
            slot, starts = int(slot), int(starts)
            parent = (int(parent_slot), parent_id)
            for proposal in rows:
                if (proposal["event"] != "checkpoint-proposed" or proposal["related"] != parent
                        or proposal["time"] >= starts):
                    continue
                if any(row["event"] == "checkpoint-applied" and row["block"] == proposal["block"]
                       and row["related"][0] == slot and row["time"] >= proposal["time"] for row in rows):
                    return dict(validator=log.name, native_slot=slot,
                                proposal_lead_ms=(starts - proposal["time"]) / 1e6)
    raise RuntimeError("no checkpoint proposed before its scheduled WAN slot start finalized")


async def run(args):
    if args.demo == "coordinated":
        if args.uncoordinated:
            raise ValueError("the coordinated demo arms the stall timer at the cut")
        args.private_proof = True
    elif args.demo == "automatic" and args.private_proof and not args.uncoordinated:
        raise ValueError("the automatic demo requires an ungated stall timer")
    if args.sustain:
        args.load = True
    if args.check_stream and (args.load or args.gap or args.probe_seconds):
        raise ValueError("stream check runs as a standalone smoke")
    if args.probe_seconds and (args.probe_seconds < 1 or args.load or args.gap):
        raise ValueError("use a positive duration for a standalone slot probe")
    if args.offline_voter and not args.restart:
        raise ValueError("--offline-voter requires --restart")
    observe = args.load or args.probe_seconds
    if args.require_adaptive_batch and (not args.checkpoint_age_ms or args.batch < 2
                                        or not args.stall_ms or observe):
        raise ValueError("--require-adaptive-batch requires an adaptive cutoff with a batch limit above one")
    if args.restart and (not args.stall_ms or observe):
        raise ValueError("restart smoke needs a primary cut")
    if args.private_proof and (not args.stall_ms or not args.batch or args.slot_ms != 300 or
            any((args.check_stream, args.gap, args.load, args.probe_seconds, args.restart))):
        raise ValueError("--private-proof requires a 300 ms primary cut with checkpoints and no other smoke mode")
    if args.uncoordinated and not args.private_proof:
        raise ValueError("--uncoordinated requires --private-proof")
    if args.race_seal and not args.uncoordinated:
        raise ValueError("--race-seal requires --uncoordinated")
    if args.offer_voter is not None and not args.race_seal:
        raise ValueError("--offer-voter requires --race-seal")
    if args.require_early_proposal and (not args.repair_offers or args.offer_voter is None):
        raise ValueError("--require-early-proposal requires offer repair and an isolated offer")
    if args.repair_offers and not args.batch:
        raise ValueError("--repair-offers requires checkpoints")
    if args.site_bps < 0 or (args.site_bps and not args.batch):
        raise ValueError("a shared site budget requires checkpoints and a positive bit rate")
    if args.transport == "paired" and (args.gap or args.check_stream):
        raise ValueError("use --drop-pair to test a paired delivery gap")
    controlled = args.private_proof and not args.uncoordinated
    limit_offers = controlled or args.offer_voter is not None
    args.output=args.output.resolve()
    args.output.mkdir()
    with tempfile.TemporaryDirectory(dir=args.output) as tmp:
        args.directory=Path(tmp)/"nodes"
        args.inventory=HERE/("private.toml" if args.private_proof else "loopback.toml")
        args.native_wan = not args.batch and args.baseline == "wan"
        if args.load or args.probe_seconds:
            if args.gap:
                raise ValueError("load tests keep the primary active and do not inject a delivery gap")
            args.load_accounts=16
        # An archived LAN offer could otherwise bypass the controlled cutoff
        # or isolated delivery restriction on the direct offer inbox.
        setup(args, limit_offers=limit_offers)
        if args.demo:
            shutil.copy2(args.directory/"client/demo.json", args.output/"demo.json")
        budget = Path(tmp)/"site-queue"
        if args.site_bps:
            budget.write_bytes(bytes(8))
        private_votes = Path(tmp)/"private-votes"
        if args.private_proof:
            private_votes.mkdir()
        for report in (args.directory/"client").glob("*-genesis.txt"):
            shutil.copyfile(report, args.output/report.name)
        processes=[]; primary=[]
        lagging=args.directory/"wan/3"
        async def launch(node):
            env=os.environ|{"SOLANA_RAYON_THREADS":"2","TOKIO_WORKER_THREADS":"2","RAYON_NUM_THREADS":"2"}
            if (args.gap or args.private_proof or args.repair_offers or args.transport == "paired"
                    or args.publish_events or args.require_before_slot or (observe and args.stall_ms)):
                env["AGAVE_STREAM_TRACE"] = "1"
            if args.site_bps and node.parent.name == "primary":
                env.update(AGAVE_SITE_QUEUE=str(budget), AGAVE_SITE_BPS=str(args.site_bps))
            if args.site_bps:
                env["AGAVE_EGRESS_TRACE"] = "1"
            if args.gap and node==gate.parent:env["AGAVE_STREAM_HOLD"]=str(gate)
            if args.private_proof and node.parent.name == "wan":
                env["AGAVE_TEST_PRIVATE_VOTES"] = str(private_votes)
                if limit_offers and int(node.name) != args.offer_voter:
                    env["AGAVE_TEST_SEAL_LIMIT"] = str(private_votes/"seal-limit")
                if controlled:
                    env["AGAVE_TEST_STALL_START"] = str(private_votes/"arm-stall")
                if args.repair_offers and args.offer_voter is not None:
                    env["AGAVE_TEST_OFFER_REPAIR_START"] = str(private_votes/"release-offer-repair")
                if int(node.name) >= 2:
                    env["AGAVE_TEST_DELAY_NOTAR"] = "1"
            proc=await asyncio.create_subprocess_exec(sys.executable,HERE/"cluster.py","node",node,env=env)
            processes.append(proc)
            return proc
        gate=args.directory/"wan/0/hold"
        release=None
        async def release_gap():
            file=gate.parent/"validator.log"
            async with asyncio.timeout(100):
                from turbine_smoke import events
                while True:
                    if file.exists():
                        rows=events(file)
                        held={r["block"] for r in rows if r["event"]=="withheld"}
                        if any(r["related"] in held for r in rows if r["event"]=="blocked"):break
                    await asyncio.sleep(.05)
            gate.unlink()
        if args.gap:
            if args.batch!=4 or args.stall_ms:raise ValueError("gap smoke requires four blocks and an active primary")
            gate.touch()
            release=asyncio.create_task(release_gap())
        async def stop(group):
            for p in group:
                if p.stdin is not None:
                    p.stdin.close()
                if p.returncode is None:
                    try:
                        p.terminate()
                    except ProcessLookupError:
                        pass
            await asyncio.gather(*(p.wait() for p in group))
        try:
            for tier in (["primary","wan"] if args.stall_ms else ["wan","primary"] if args.batch else ["primary"]):
                if tier=="primary" and args.batch and not args.stall_ms:
                    for specfile in sorted(args.directory.glob("wan/*/node.json")):
                        host,port=address(json.loads(specfile.read_text())["peer"],9).rsplit(":",1)
                        async with asyncio.timeout(60):
                            while True:
                                try:
                                    _,w=await asyncio.open_connection(host,int(port));w.close();await w.wait_closed();break
                                except OSError:await asyncio.sleep(.1)
                nodes = sorted((args.directory/tier).iterdir(), key=lambda path: int(path.name))
                for i,node in enumerate(nodes):
                    p=await launch(node)
                    if node==lagging: lagging_proc=p
                    if tier=="primary":primary.append(p)
                    if i==0:
                        host,port=json.loads((node/"node.json").read_text())["peer"].split(":")
                        for _ in range(600):
                            if p.returncode is not None:raise RuntimeError(f"{tier} entrypoint exited")
                            try:
                                _,w=await asyncio.open_connection(host,int(port))
                                w.close();await w.wait_closed();break
                            except OSError:await asyncio.sleep(.1)
                        else:raise TimeoutError(f"{tier} entrypoint")
            if args.check_stream:
                from turbine_smoke import before_checkpoints
                certified = await asyncio.to_thread(before_checkpoints,args.directory/"primary/0/validator.log")
                early = await asyncio.to_thread(before_checkpoints,args.directory/"wan/1/validator.log",certified)
                for i in range(4):
                    (args.directory/"primary"/str(i)/"release-checkpoints").touch()
            cmd=[sys.executable,HERE/"cluster.py","client",args.directory/"client"]
            if args.load:
                warmup, seconds, drain, window = (20, 90, 30, 10) if args.sustain else (2, 4, 12, 1)
                cmd=[sys.executable,HERE/"load.py",args.directory/"client",args.output/"load",
                     "--workers","2","--rpc-batch","4","--warmup",str(warmup),"--seconds",str(seconds),
                     "--drain",str(drain),"--window-seconds",str(window)]
            if args.check_stream:
                cmd.append("--show-blocks")
            if args.probe_seconds:
                cmd=[sys.executable,HERE/"cluster.py","probe-slots",args.directory/"client","--seconds",str(args.probe_seconds)]
            if args.stall_ms and not observe:
                cmd.append("--recover")
            if args.restart:cmd.append("--restart")
            if args.offline_voter:cmd.append("--wait-after-takeover")
            if args.private_proof:cmd.extend(["--private-votes",private_votes])
            p=await asyncio.create_subprocess_exec(*cmd,stdout=asyncio.subprocess.PIPE,
                stdin=asyncio.subprocess.PIPE if args.offline_voter or args.private_proof else None,
                env=os.environ|{"SOLANA_RAYON_THREADS":"2","RAYON_NUM_THREADS":"2"}|({"AGAVE_STREAM_DUMP":str(args.output/"seal.bin")} if args.gap or args.check_stream else {}))
            processes.append(p)
            fault_times = {}
            with (args.output/"client.log").open("x") as log:
                while line:=await p.stdout.readline():
                    msg=line.decode().strip();print(msg,flush=True);print(msg,file=log,flush=True)
                    if args.private_proof and msg=="Ready to delay votes":
                        if limit_offers:
                            (private_votes/"seal-limit").write_text("0\n")
                        (private_votes/"hold").touch(exist_ok=False)
                        p.stdin.write(b"continue\n")
                        await p.stdin.drain()
                    if limit_offers and msg.startswith("PRIVATE FUNDING SLOT "):
                        limit = private_votes/"seal-limit.new"
                        limit.write_text(f"{int(msg.split()[-1])}\n")
                        limit.replace(private_votes/"seal-limit")
                    if msg=="Ready for primary cut":
                        if args.private_proof:
                            client_dir = args.directory/"client"
                            proof = json.loads((client_dir/"private.json").read_text())
                            if controlled:
                                proof["ready_before_cut"] = await wait_ready(args.directory,proof)
                            shutil.copyfile(client_dir/"private-proof"/proof["file"],args.output/"private-proof.bin")
                            proof["wan_before_cut"] = await snapshot_private(args.directory,proof)
                            (args.output/"private.json").write_text(json.dumps(proof,indent=2)+"\n")
                            if args.race_seal:
                                proof["trailing_offer"] = await partial_offer(args.directory,proof["application_slot"])
                                if args.offer_voter is not None and set(proof["trailing_offer"]["offered_unix_ns"]) != {str(args.offer_voter)}:
                                    raise RuntimeError("the trailing checkpoint reached an unexpected WAN voter")
                        if any(validator.returncode is not None for validator in primary):
                            raise RuntimeError("a primary validator exited before the cut")
                        fault_times["cut_requested"] = time.monotonic_ns()
                        fault_times["cut_unix_ns"] = time.time_ns()
                        (args.output/"cut.monotonic-ns").write_text(str(fault_times["cut_requested"])+"\n")
                        for validator in primary:
                            validator.send_signal(signal.SIGUSR1)
                        exits = await asyncio.gather(*(validator.wait() for validator in primary))
                        if any(exits):
                            raise RuntimeError(f"unexpected primary exit status: {exits}")
                        fault_times["primary_stopped"] = time.monotonic_ns()
                        if args.private_proof:
                            proof["wan_before_release"] = await snapshot_private(args.directory,proof)
                            if args.repair_offers and args.offer_voter is not None:
                                proof["cut_schedule"] = await cut_schedule(args.directory)
                                (private_votes/"release-offer-repair").touch(exist_ok=False)
                            (args.output/"private.json").write_text(json.dumps(proof,indent=2)+"\n")
                            if controlled:
                                (private_votes/"arm-stall").touch(exist_ok=False)
                            (private_votes/"hold").unlink()
                            fault_times["votes_released"] = time.monotonic_ns()
                            p.stdin.write(b"continue\n")
                            await p.stdin.drain()
                            p.stdin.close()
                    if msg.startswith("TAKEOVER "):
                        fault_times["takeover_observed"] = time.monotonic_ns()
                    if args.restart and msg.startswith("TAKEOVER "):
                        # The default checks a behind application cursor on a current native
                        # ledger. The offline trial also requires progress with three voters.
                        if args.offline_voter:
                            await stop([lagging_proc])
                            fault_times["wan_voter_stopped"] = time.monotonic_ns()
                        prior=(lagging/"custody/verified-head").read_bytes()
                        if args.offline_voter:
                            p.stdin.write(b"continue\n")
                            await p.stdin.drain()
                            p.stdin.close()
            if await p.wait():raise RuntimeError("Agave proof verification failed")
            if args.stall_ms and not observe:
                evidence = json.loads((args.directory/"client/handover.json").read_text())
                if args.checkpoint_age_ms:
                    sizes = {}
                    for line in (args.output/"client.log").read_text().splitlines():
                        if line.startswith("COMPACT "):
                            _, count, _, slot = line.split()
                            count = int(count)
                            if sizes.setdefault(slot, count) != count or not 1 <= count <= args.batch:
                                raise RuntimeError(f"invalid adaptive checkpoint size at native slot {slot}")
                    if args.require_adaptive_batch and not any(count > 1 for count in sizes.values()):
                        raise RuntimeError("adaptive cutoff verified no multi-block checkpoint")
                    evidence["checkpoint_sizes"] = sizes
                evidence["fault_monotonic_ns"] = fault_times
                evidence["stall_ms"] = args.stall_ms
                evidence["blocks_per_checkpoint"] = args.batch
                evidence["primary_cut_signal"] = signal.SIGKILL.name
                evidence["transport"] = args.transport
                if args.transport == "paired":
                    evidence["pair_protocol"] = args.pair_protocol
                evidence["site_bps"] = args.site_bps
                evidence["publish_events"] = args.publish_events
                evidence["checkpoint_age_ms"] = args.checkpoint_age_ms
                evidence["seed"] = args.seed
                evidence["offline_wan_voter"] = 3 if args.offline_voter else None
                if args.private_proof:
                    evidence["controlled"] = controlled
                    cut = fault_times["cut_requested"]
                    expected = evidence["successors"][-1]["block_id"]
                    async with asyncio.timeout(10):
                        while True:
                            heads = wan_heads(args.directory)
                            if len(heads) == 5 and all(head["application_id"] == expected for head in heads.values()):
                                break
                            await asyncio.sleep(.05)
                    for voter, clocks in voter_clocks(args.directory).items():
                        if int(clocks[f"authority-{voter}"][0]) < cut:
                            raise RuntimeError(f"WAN voter {voter} applied takeover before the primary cut")
                    if args.repair_offers and args.offer_voter is not None:
                        evidence["offer_repair"] = verify_offer_repair(
                            args.directory, proof, args.offer_voter, fault_times["cut_unix_ns"])
                        if args.require_early_proposal and not evidence["offer_repair"].get("proposed_before_timeout"):
                            raise RuntimeError("the repaired checkpoint was not proposed before its native block timeout")
                (args.output/"handover.json").write_text(json.dumps(evidence,indent=2)+"\n")
            if args.transport == "paired":
                from turbine_smoke import events

                direct = "pair-quic" if args.pair_protocol == "quic" else "paired"
                for log in args.directory.glob("wan/*/validator.log"):
                    rows = events(log)
                    if int(log.parent.name) == args.drop_pair:
                        if any(row["event"] == "paired" for row in rows):
                            raise RuntimeError("the disabled pair delivered an original")
                        if not any(row["event"] == "repaired" for row in rows):
                            raise RuntimeError("the disabled pair did not recover an original from a WAN peer")
                        if args.private_proof:
                            repaired = {r["block"]: r["time"] for r in rows if r["event"] == "repaired"}
                            votes = {r["block"]: r["time"] for r in reversed(rows) if r["event"] == "vote"}
                            if not any(r["event"] == "admitted" and
                                       repaired.get(r["related"], r["time"] + 1) <= r["time"] <= votes.get(r["block"], 0)
                                       for r in rows):
                                raise RuntimeError("no matching protective vote after paired original repair")
                    elif not any(row["event"] == direct for row in rows):
                        raise RuntimeError(f"WAN voter {log.parent.name} received no {args.pair_protocol} paired originals")
            if args.check_stream:
                from turbine_smoke import confirm_stream
                confirm_stream(args.output,early)
            if args.load:
                result=json.loads((args.output/"load/summary.json").read_text())
                if not result["certificate_reader_inclusion_ms"]["n"]:
                    raise RuntimeError("no independent client-verified inclusion receipts")
                if args.batch and not result["verified_by_both_readers"]:
                    raise RuntimeError("no submitted transfer was verified by both clients")
                if args.sustain:
                    windows = json.loads((args.output/"load/windows.json").read_text())
                    stalled = [w["start_s"] for w in windows if not w["offered"] or not w["hard_cohort_verified"]]
                    if stalled:
                        raise RuntimeError(f"no measured sends or matching hard executions in windows starting at {stalled}")
                    from receipt_progress import progress
                    readers = progress(args.output / "load")
                    for stage, counts in readers.items():
                        if 0 in counts:
                            stalled = [w["start_s"] for w, count in zip(windows, counts) if count == 0]
                            raise RuntimeError(f"{stage} client verified no new block tips in windows starting at {stalled}")
            if args.stall_ms and observe:
                verify_active_stall(args.directory, args.output)
            if args.restart:
                restored=[line.split() for line in (args.output/"client.log").read_text().splitlines() if line.startswith("RESTORED CLIENT ")]
                if len(restored) != 2:
                    raise RuntimeError("expected both recovery successors to survive client restart")
                expected = int(restored[-1][2]), restored[-1][3]
                cursor_path=lagging/"custody/verified-head"
                if application_head(prior)[0] + 2 > expected[0]:
                    raise RuntimeError("the saved WAN voter cursor is already past the takeover boundary")
                if not args.offline_voter:
                    await stop([lagging_proc])
                    cursor_path.write_bytes(prior)
                voter=await launch(lagging)
                cursors = [args.directory/"wan"/str(i)/"custody/verified-head" for i in range(4)]
                async with asyncio.timeout(90):
                    while True:
                        if voter.returncode is not None:raise RuntimeError("restarted WAN validator exited")
                        if all(cursor.exists() and application_head(cursor.read_bytes()) == expected for cursor in cursors):
                            break
                        await asyncio.sleep(.15)
                (args.output/"validator-resume.log").write_text("WAN voter 3 resumed at application block "+" ".join(restored[-1][2:4])+"\n")
            if release is not None:
                await release
                # The client may finish while the repaired voter is still catching up.
                from turbine_smoke import repair_vote
                async with asyncio.timeout(30):
                    while not (proof:=repair_vote(gate.parent/"validator.log",args.output/"client.log")):
                        await asyncio.sleep(.1)
                slot,digest=proof["admitted"]["block"]
                shutil.copyfile(gate.parent/"custody"/f"{slot}-{digest}",args.output/"checkpoint.bin")
        finally:
            if release is not None:
                release.cancel()
                await asyncio.gather(release,return_exceptions=True)
            await stop(processes)
            if args.offline_voter or args.private_proof:
                (args.output/"wan-heads.json").write_text(json.dumps(wan_heads(args.directory), indent=2) + "\n")
            if args.private_proof:
                clocks = voter_clocks(args.directory)
                (args.output/"voter-clocks.json").write_text(json.dumps(clocks, indent=2)+"\n")
            for path in args.directory.glob("*/*/*.log"):
                shutil.copy2(path,args.output/f"{path.parent.parent.name}-{path.parent.name}-{path.name}")
            if args.site_bps:
                egress_summary(args.output)
    if args.require_before_slot:
        proof = verify_before_slot(args.output)
        (args.output/"early-checkpoint.json").write_text(json.dumps(proof, indent=2) + "\n")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    parser.add_argument("--check-stream",action="store_true")
    parser.add_argument("--probe-seconds",type=int,help="observe slot production via RPC without submitting load")
    parser.add_argument("--slot-ms",type=int,choices=(20,300),default=300)
    parser.add_argument("--seed",type=int,help="pin development validator identities and the local leader schedule")
    parser.add_argument("--baseline",choices=("lan","wan"),default="wan")
    add_profile_options(parser)
    parser.add_argument("--gap",action="store_true")
    parser.add_argument("--load",action="store_true",help="smoke-test the unpaced sender and independent proof readers")
    parser.add_argument("--sustain", action="store_true",
                        help="require hard execution receipts in every 10-second window of a 90-second unpaced run")
    parser.add_argument("--restart",action="store_true")
    parser.add_argument("--offline-voter",action="store_true",help="stop WAN voter 3 during both recovery payments")
    parser.add_argument("--require-early-proposal",action="store_true",
                        help="verify that the repaired offer entered its native proposal before the block timeout")
    parser.add_argument("--require-before-slot", action="store_true",
                        help="require a WAN checkpoint to be proposed before its scheduled slot and finalize")
    parser.add_argument("--drop-pair",type=int,help="disable direct originals for this WAN voter and verify peer repair")
    parser.add_argument("--site-bps",type=int,default=0,help="shared loopback egress cap for original payloads")
    parser.add_argument("--require-adaptive-batch",action="store_true",
                        help="require a multi-block checkpoint in the adaptive cutoff")
    parser.add_argument("--private-proof",action="store_true",help="verify a client-only native proof before cutting the primary")
    parser.add_argument("--uncoordinated",action="store_true",help="allow all LAN checkpoint offers and observe the natural cutoff race")
    parser.add_argument("--race-seal",action="store_true",help="trigger the cut during a trailing checkpoint offer")
    parser.add_argument("--offer-voter",type=int,choices=range(5),help="deliver the trailing offer to only this WAN voter in a race trial")
    args=parser.parse_args()
    resolve_profile(args)
    asyncio.run(asyncio.wait_for(run(args),240))
    if args.gap:
        from turbine_smoke import verify
        verify(args.output)
