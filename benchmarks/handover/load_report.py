"""Join the client's monotonic submission and proof traces by transaction signature."""
import argparse
from collections import Counter
import gzip
import json
import math
from pathlib import Path


def distribution(values):
    values = sorted(values)
    return {"n":len(values), **{f"p{p}": values[math.ceil(len(values)*p/100)-1] if values else None
                               for p in (50, 95, 99, 99.9)}}


def report(path, window_seconds=None, *, verify=False):
    params = json.loads((path / "parameters.json").read_text())
    start, stop, end = (params[k] for k in ("measure_start", "measure_stop", "drain_stop"))
    seconds = (stop-start) / 1e9
    windows = []
    if window_seconds is None:
        window_seconds = params.get("window_seconds")
    if window_seconds is not None:
        if window_seconds <= 0:
            raise ValueError("window length must be positive")
        width = window_seconds * 1_000_000_000
        windows = [dict(start_s=(left-start)/1e9, duration_s=(min(left+width, stop)-left)/1e9,
                        offered=0, hard_executed=0, hard_from_warmup=0, primary_cohort_executed=0)
                   for left in range(start, stop, width)]
    sends, statuses = {}, Counter()
    offered = 0
    def read_trace(file):
        return gzip.open(file,"rt") if file.suffix==".gz" else file.open()
    send_files=sorted(path.glob("sender-*.tsv")) or sorted(path.glob("sender-*.tsv.gz"))
    if len(send_files)!=params["workers"]:
        raise ValueError("missing worker traces")
    for file in send_files:
        with read_trace(file) as rows:
            for row in rows:
                when, ack, sig, state = row.split()
                when = int(when)
                if sig in sends:
                    raise ValueError("duplicate workload signature")
                sends[sig] = when
                if start <= when < stop:
                    statuses[state] += 1
                    offered += 1
                    if windows:
                        windows[(when-start)//width]["offered"] += 1
    collision = bool(params["batch"])
    hard = "hard" if collision else "native"
    blocks, timings, completions, landed = {}, {}, {}, {}
    first_order = {}
    independent_replay = params.get("independent_replay", False)

    def receipts_for(stage):
        traces = [(stage, False)]
        if independent_replay and stage == hard:
            traces.append((stage + "-replay", True))
        for trace, replay in traces:
            file = path / f"{trace}.tsv"
            with read_trace(file if file.exists() else file.with_suffix(".tsv.gz")) as rows:
                for row in rows:
                    when, event, *fields = row.split()
                    if event == "LOCALLY_VERIFIED":
                        if fields[3] != "ok":
                            continue
                        event, fields = "EXEC", fields[:3]
                    elif event in ("SOFT_FINALIZED", "HARD_FINALIZED"):
                        event = "ORDER"
                    if not replay or event == "EXEC":
                        yield int(when), event, fields

    for stage in (("primary", hard) if collision else (hard,)):
        block_rows, seen = {}, {"ORDER":set(), "EXEC":set()}
        samples = {"ORDER":[], "EXEC":[]}
        completed = Counter()
        block_load = Counter()
        for when, event, fields in receipts_for(stage):
            if when > end:
                continue
            if event == "BLOCK":
                tag, slot, digest, shreds, limit = fields
                if tag != stage or int(limit) <= 0:
                    raise ValueError("invalid source block record")
                key = (int(slot),digest)
                block_rows.setdefault(key, (when, int(shreds), int(limit)))
            elif event in seen:
                tag, slot, sig = fields
                if tag != stage:
                    raise ValueError("invalid receipt stage")
                if sig not in sends or sig in seen[event]:
                    continue
                seen[event].add(sig)
                sent = sends[sig]
                if when < sent:
                    raise ValueError("proof predates client submission")
                if start <= when < stop:
                    completed[event] += 1
                    if event == "EXEC" and sent >= start:
                        completed["cohort_exec"] += 1
                        if windows and stage == "primary":
                            windows[(when-start)//width]["primary_cohort_executed"] += 1
                    if windows and stage == hard and event == "EXEC":
                        bucket = windows[(when-start)//width]
                        bucket["hard_executed"] += 1
                        bucket["hard_from_warmup"] += sent < start
                if start <= sent < stop:
                    samples[event].append((when-sent)/1e6)
                    if params.get("receipt_profile") and event == "ORDER" and stage in ("primary", "native"):
                        first_order[sig] = when
                if event == "EXEC":
                    block_load[int(slot)] += 1
        blocks[stage] = block_rows
        landed[stage] = seen["EXEC"]
        timings[stage] = {event:distribution(values) for event, values in samples.items()}
        completions[stage] = dict(ordered=completed["ORDER"], executed=completed["EXEC"], cohort_executed=completed["cohort_exec"])
        measured = [(slot, used, limit) for (slot,_),(t,used,limit) in block_rows.items() if start <= t < stop]
        timings[stage]["block_occupancy"] = {
            "shred_limit_percent":distribution([100*used/limit for _,used,limit in measured]),
            "successful_workload_transfers_per_block":distribution([block_load[slot] for slot,_,_ in measured])}
    def observed(stage, boundary):
        return {key for key, (t,_,_) in blocks[stage].items() if t < boundary}
    points = {}
    if collision:
        for label, boundary in (("start",start),("stop",stop),("drain",end)):
            local, remote = observed("primary",boundary), observed(hard,boundary)
            points[label] = {"primary":len(local), "hard":len(remote),
                             "primary_only":len(local-remote), "hard_only":len(remote-local)}
    receipts = independent = None
    if params.get("receipt_profile"):
        observed_signatures = set()
        samples = []
        file = path/"receipt.tsv"
        with read_trace(file if file.exists() else file.with_suffix(".tsv.gz")) as rows:
            for row in rows:
                fields = row.split()
                if len(fields) != 5 or fields[1] not in ("RECEIPT", "SOFT_FINALIZED") or fields[2] != "receipt":
                    continue
                when,sig = int(fields[0]),fields[4]
                sent = sends.get(sig)
                if sent is None or sig in observed_signatures or when > end:
                    continue
                if when < sent:
                    raise ValueError("receipt predates submission")
                observed_signatures.add(sig)
                if start <= sent < stop:
                    samples.append((when-sent)/1e6)
                    first_order[sig] = min(when, first_order.get(sig, when))
        independent = distribution(samples)
        receipts = distribution([(when-sends[sig])/1e6 for sig, when in first_order.items()])
    backlog = 0
    for window in windows:
        cohort = window["hard_executed"] - window["hard_from_warmup"]
        window["hard_cohort_verified"] = cohort
        window["hard_cohort_tps"] = cohort / window["duration_s"]
        window["hard_delivery_tps"] = window["hard_executed"] / window["duration_s"]
        backlog += window["offered"] - cohort
        window["cohort_sends_awaiting_receipt"] = backlog
    headline = {"hard_verified_tps":completions[hard]["cohort_executed" if params.get("throughput_cohort") else "executed"]/seconds,
                "hard_cohort_tps":completions[hard]["cohort_executed"]/seconds,
                "hard_delivery_tps":completions[hard]["executed"]/seconds,
                "soft_p50_ms":receipts["p50"] if receipts and collision else None,
                "native_order_p50_ms":receipts["p50"] if receipts and not collision else None,
                "lan_execution_p50_ms":timings["primary"]["EXEC"]["p50"] if collision else None,
                "hard_p50_ms":timings[hard]["EXEC"]["p50"]}
    if independent_replay:
        headline["local_verification_p50_ms"] = headline["hard_p50_ms"]
        headline["hard_finality_p50_ms"] = timings[hard]["ORDER"]["p50"]
        for stage, metrics in timings.items():
            kind = "SOFT_FINALIZED" if stage == "primary" else "HARD_FINALIZED"
            metrics[kind] = metrics.pop("ORDER")
            metrics["LOCALLY_VERIFIED"] = metrics.pop("EXEC")
    result = {"headline":headline, "offered_tps":offered/seconds, "offered_in_window":offered,
              "submission_responses_for_window":dict(statuses), "rpc_ack_fraction":statuses["ack"]/offered if offered else None,
              "completions_in_window":completions, "verified_through_drain":len(landed[hard]),
              "verified_by_both_readers":len(landed[hard] & landed["primary"]) if collision else None,
              "window_sends_without_hard_execution_by_drain":offered - timings[hard]["LOCALLY_VERIFIED" if independent_replay else "EXEC"]["n"],
              "offered_total":len(sends), "source_blocks":{"hard_through_drain":len(blocks[hard]),"client_observed_lag":points},
              "stages":timings,"client_verified_inclusion_ms":receipts, "certificate_reader_inclusion_ms":independent}
    outputs = {"summary.json": result}
    if windows:
        if collision:
            # Compare block identities to include warmup at the window boundary and
            # tolerate a hard reader occasionally overtaking the primary reader.
            for w in windows:
                right = start + round((w["start_s"]+w["duration_s"])*1e9)
                w["primary_blocks_awaiting_hard"] = len(observed("primary",right)-observed(hard,right))
        outputs["windows.json"] = windows
    for name, content in outputs.items():
        file = path / name
        if verify:
            if json.loads(file.read_text()) != content:
                raise ValueError(f"{name} differs from the raw traces")
        else:
            file.write_text(json.dumps(content, indent=2)+"\n")
    return result


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("traces",type=Path)
    parser.add_argument("--window-seconds", type=int, help="also emit completion counts in successive windows")
    parser.add_argument("--verify", action="store_true", help="compare raw traces to the saved summary and windows")
    args = parser.parse_args()
    print(json.dumps(report(args.traces, args.window_seconds, verify=args.verify), indent=2))
