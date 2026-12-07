"""Repeat the client-only proof cutoff at each stall window and summarize the local clocks."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import base58

from cluster import HERE, PROOF, TOOLS, add_profile_options, resolve_profile
from turbine_smoke import events


def summarize(run, offer_voter=None):
    evidence = json.loads((run / "handover.json").read_text())
    private = json.loads((run / "private.json").read_text())
    heads = json.loads((run / "wan-heads.json").read_text())
    clocks = json.loads((run / "voter-clocks.json").read_text())
    fault = evidence["fault_monotonic_ns"]
    cut = fault["cut_requested"]
    cut_wall = fault["cut_unix_ns"]
    times = evidence["client_monotonic_ns"]
    takeover = evidence["takeover"]
    successor, = evidence["successors"]
    if len(heads) != 5 or any((head["application_slot"], head["application_id"])
                              != (successor["slot"], successor["block_id"]) for head in heads.values()):
        raise ValueError("the WAN cursors did not converge on both clients' recovery successor")
    if set(clocks) != set(heads):
        raise ValueError("missing WAN voter clocks")
    target = (takeover["slot"], takeover["block_id"])
    boundary = target[0].to_bytes(8, "big").hex() + base58.b58decode(target[1]).hex()
    if successor["parent_block_id"] != target[1] or successor["slot"] != target[0] + 1:
        raise ValueError("recovery did not extend the agreed takeover boundary")
    if not evidence["pending"]["hard_before_takeover"] or any(
        private.get(key) != value for key, value in evidence["private_proof"].items()
    ):
        raise ValueError("the result does not preserve the client-verified private proof")
    for phase in ("wan_before_cut", "wan_before_release"):
        snapshot = private[phase]
        if set(snapshot) != set(heads) or any(
            max(head["native_slot"], head["rpc_finalized_slot"]) >= private["native_slot"]
            or head["application_slot"] >= private["funding_slot"] for head in snapshot.values()
        ):
            raise ValueError(f"{phase} does not establish that the WAN was behind the private proof")
    if evidence["controlled"] and (
        target != (private["application_slot"], private["application_id"])
        or set(private["ready_before_cut"]) != set(heads)
        or max(private["ready_before_cut"].values()) > cut_wall
    ):
        raise ValueError("the coordinated cutoff did not have the same ready checkpoint at every voter")
    if not cut < fault["primary_stopped"] <= fault["votes_released"] < times["takeover_verified"] < times["first_successor_verified"]:
        raise ValueError("cut, vote release, takeover, and successor clocks are out of order")
    if "authority_verified" in times and not (
        cut < times["authority_verified"] <= times["recovery_ready"] <= times["takeover_verified"]
    ):
        raise ValueError("client authority and recovery readiness clocks are out of order")

    def seconds(stamp, start=cut):
        return round((int(stamp) - start) / 1e9, 6)

    voters = {}
    trailing = private.get("trailing_offer")
    recipients = set()
    for index, stamps in clocks.items():
        authority = stamps[f"authority-{index}"]
        if authority[2] != boundary or int(authority[0]) < cut:
            raise ValueError(f"WAN voter {index} recorded takeover at a different boundary or before the cut")
        observations = [int(stamp[0]) for name, stamp in stamps.items()
                        if name.startswith("head-") and stamp[2] == boundary and int(stamp[1]) < int(authority[1])]
        if not observations:
            raise ValueError(f"WAN voter {index} has no applied checkpoint before takeover")
        if evidence["controlled"] and not fault["primary_stopped"] <= int(stamps["armed"][0]) < int(authority[0]):
            raise ValueError(f"WAN voter {index} armed the stall timer outside the controlled cutoff")
        rows = events(run / f"wan-{index}-validator.log")
        if trailing and any(row["event"] == "offered" and row["block"] == (trailing["slot"], trailing["block_id"])
                            for row in rows):
            recipients.add(index)
        trace = {kind: min((seconds(row["time"], cut_wall) for row in rows
                            if row["event"] == kind and row["block"] == target), default=None)
                 for kind in ("received", "executed", "offered", "offer-repaired", "ready", "checkpoint-proposed")}
        voters[index] = dict(trace, checkpoint_applied_s=seconds(min(observations)),
                             authority_applied_s=seconds(authority[0]))
        vote = stamps.get(f"{boundary}-{index}")
        if vote:
            voters[index]["stall_signed_s"] = seconds(vote[0])
            voters[index]["stall_elapsed_s"] = seconds(vote[1], 0)
    if offer_voter is not None and recipients != {str(offer_voter)}:
        raise ValueError(f"expected the trailing offer only at WAN voter {offer_voter}, observed {sorted(recipients)}")
    if trailing:
        trailing = dict(trailing, direct_recipients=sorted(recipients))
    stages = {stage + "_s": seconds(times[stage]) for stage in ("authority_verified", "recovery_ready") if stage in times}
    return dict(**stages, takeover_s=seconds(times["takeover_verified"]),
                successor_s=seconds(times["first_successor_verified"]),
                takeover_application_slot=target[0], private=evidence["private_proof"],
                trailing_offer=trailing, offer_repair=evidence.get("offer_repair"), voters=voters)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    add_profile_options(parser, sweep=True)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--uncoordinated", action="store_true")
    parser.add_argument("--race-seal", action="store_true")
    parser.add_argument("--offer-voter", type=int, choices=range(5))
    parser.add_argument("--require-early-proposal", action="store_true")
    parser.add_argument("--require-before-slot", action="store_true")
    parser.add_argument("--drop-pair", type=int)
    parser.add_argument("--site-bps", type=int, default=0)
    parser.add_argument("--seed", type=int, help="pin development validator identities and the local leader schedule")
    args = parser.parse_args()
    resolve_profile(args, sweep=True)
    if args.demo == "automatic":
        args.uncoordinated = True
    if args.demo == "coordinated" and args.uncoordinated:
        parser.error("the coordinated demo arms the stall timer at the cut")
    if args.trials < 1 or any(value < 1 for value in args.stall_ms) or len(set(args.stall_ms)) != len(args.stall_ms):
        parser.error("use positive trials and distinct positive stall windows")
    if args.race_seal and not args.uncoordinated:
        parser.error("--race-seal requires --uncoordinated")
    if args.offer_voter is not None and not args.race_seal:
        parser.error("--offer-voter requires --race-seal")
    if args.require_early_proposal and (not args.repair_offers or args.offer_voter is None):
        parser.error("--require-early-proposal requires offer repair and an isolated offer")
    args.output.mkdir()
    tools = (PROOF, TOOLS / "collision/agave-validator")
    hashes = {}
    for tool in tools:
        with tool.open("rb") as binary:
            hashes[tool.name] = hashlib.file_digest(binary, "sha256").hexdigest()
    results = dict(coordinated=not args.uncoordinated, binary_sha256=hashes, trials=[])
    if args.transport == "paired":
        results["pair_protocol"] = args.pair_protocol
    if args.seed is not None:
        results["seed"] = args.seed
    if args.offer_voter is not None:
        results["trailing_offer_voter"] = args.offer_voter
    for count in range(1, args.trials + 1):
        for stall in args.stall_ms:
            name = f"{stall}ms-{count}"
            run = args.output / name
            cmd = [sys.executable, HERE / "smoke.py", run, "--private-proof", "--batch", str(args.batch), "--stall-ms", str(stall)]
            if args.uncoordinated:
                cmd.append("--uncoordinated")
            if args.race_seal:
                cmd.append("--race-seal")
            if args.offer_voter is not None:
                cmd.extend(["--offer-voter", str(args.offer_voter)])
            if args.demo:
                cmd.extend(["--demo", args.demo])
            cmd.append("--repair-offers" if args.repair_offers else "--no-repair-offers")
            if args.require_early_proposal:
                cmd.append("--require-early-proposal")
            if args.require_before_slot:
                cmd.append("--require-before-slot")
            cmd.extend(["--transport", args.transport, "--site-bps", str(args.site_bps)])
            if args.transport == "paired":
                cmd.extend(["--pair-protocol", args.pair_protocol])
            if args.drop_pair is not None:
                cmd.extend(["--drop-pair", str(args.drop_pair)])
            cmd.append("--publish-events" if args.publish_events else "--no-publish-events")
            cmd.extend(["--checkpoint-age-ms", str(args.checkpoint_age_ms)])
            if args.lan_propagation_ms is not None:
                cmd.extend(["--lan-propagation-ms", str(args.lan_propagation_ms)])
            if args.seed is not None:
                cmd.extend(["--seed", str(args.seed)])
            with run.with_suffix(".log").open("x") as log:
                process = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT)
            record = dict(name=name, stall_ms=stall, exit_code=process.returncode)
            if process.returncode == 0:
                try:
                    record.update(summarize(run, args.offer_voter))
                except (KeyError, ValueError, OSError) as error:
                    record["error"] = str(error)
            print(name, record.get("error", record.get("takeover_s", "failed")), flush=True)
            results["trials"].append(record)
            (args.output / "summary.json").write_text(json.dumps(results, indent=2) + "\n")
    if any(row["exit_code"] or "error" in row for row in results["trials"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
