#!/usr/bin/env python3
"""Compare Agave LAN and WAN finalized transfer throughput."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import sys


HERE = Path(__file__).resolve().parent
STOCK_SLOTS = (200, 100)
SHORT_SLOTS = (50, 20, 10)


def validator_digest(directory, binary, slot):
    path = directory / "profile.json"
    profile = json.loads(path.read_text())
    if (
        not isinstance(profile, dict)
        or profile.get("binary") != binary
        or profile.get("slot_ms") != slot
    ):
        raise ValueError(f"unexpected validator profile in {path}")
    digest = profile.get("sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", digest):
        raise ValueError(f"missing or invalid validator SHA-256 in {path}")
    return digest.lower()


def read_measurements(output, slots):
    rates = {}
    for slot in slots:
        binary = "agave-short" if slot in SHORT_SLOTS else "agave-validator"
        rates[str(slot)] = {}
        digests = {}
        for network in ("lan", "wan"):
            directory = output / f"{network}-{slot}"
            digests[network] = validator_digest(directory, binary, slot)
            row = json.loads((directory / "summary.json").read_text())
            if row.get("measurement_status") or row["seconds"] <= 0:
                raise ValueError(f"incomplete measurement for {network} at {slot} ms")
            rates[str(slot)][network] = row["successful_transfers"] / row["seconds"]
        if digests["lan"] != digests["wan"]:
            raise ValueError(
                f"validator SHA-256 mismatch at {slot} ms (LAN {digests['lan']}, WAN {digests['wan']})"
            )
    return rates


def report(rates, slots):
    print("Slot target | Agave build      | LAN finalized TPS | WAN finalized TPS | LAN / WAN")
    for slot in slots:
        build = "Timing-adjusted" if slot in SHORT_SLOTS else "Stock"
        row = rates[str(slot)]
        lan, wan = row["lan"], row["wan"]
        ratio = f"{lan / wan:.2f}×" if wan else "n/a"
        print(f"{slot:>8} ms | {build:<16} | {lan:>17,.0f} | {wan:>17,.0f} | {ratio}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", nargs=4, metavar=("INVENTORY", "SSH_KEY", "GENESIS", "OUTPUT"),
                        help="run on prepared hosts and save to a new directory")
    parser.add_argument("--short-binary", type=Path, help="also run 50, 20 and 10 ms with this timing-adjusted validator")
    args = parser.parse_args()
    slots = STOCK_SLOTS + SHORT_SLOTS
    if args.run:
        if args.short_binary and not args.short_binary.is_file():
            parser.error(f"missing timing-adjusted validator: {args.short_binary}")
        lease, key, genesis, output = map(Path, args.run)
        output = output.expanduser()
        output.mkdir(parents=True, exist_ok=False)
        sweep = [sys.executable, HERE / "sweep.py", lease, key, genesis, output,
                 "--seconds", "60"]
        subprocess.run([*sweep, "--slots", *map(str, STOCK_SLOTS)], check=True)
        if args.short_binary:
            subprocess.run([*sweep, "--slots", *map(str, SHORT_SLOTS), "--short-binary", args.short_binary], check=True)
        else:
            slots = STOCK_SLOTS
        try:
            rates = read_measurements(output, slots)
        except (OSError, KeyError, ValueError) as error:
            sys.exit(f"Cannot report the complete comparison: {error}")
    else:
        if args.short_binary:
            parser.error("--short-binary requires --run")
        rates = json.loads((HERE / "results/throughput.json").read_text())
    report(rates, slots)
