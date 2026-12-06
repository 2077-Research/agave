"""Build stock private-devnet genesis files with identical accounts and different slot targets."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

import base58
from nacl.signing import SigningKey


SLOTS = (200, 100, 50, 20, 10)
TICKS = 16


def create(binary, output):
    os.umask(0o077)
    output.mkdir()
    keys = output / "keys"
    keys.mkdir()
    created = datetime.now(timezone.utc).isoformat(timespec="seconds")
    keygen = binary / "solana-keygen"
    faucet = keys / "faucet.json"
    def key(path):
        subprocess.run([keygen, "new", "--silent", "--no-bip39-passphrase", "--outfile", path],
                       check=True, stdout=subprocess.DEVNULL)
    key(faucet)
    common = [binary / "solana-genesis", "--creation-time", created, "--cluster-type", "development",
              "--slots-per-epoch", "8192", "--hashes-per-tick", "sleep", "--ticks-per-slot", str(TICKS),
              "--faucet-pubkey", faucet, "--faucet-lamports", "100000000000000"]
    for i in range(4):
        node = keys / str(i)
        node.mkdir()
        identity, vote, stake = [node / (name + ".json") for name in ("identity", "vote", "stake")]
        for path in (identity, vote, stake):
            key(path)
        bls = subprocess.check_output([keygen, "bls-pubkey", identity], text=True).strip()
        common.extend(["--bootstrap-validator", identity, vote, stake, "--bootstrap-validator-bls-pubkey", bls])
    accounts, payers = {}, []
    for _ in range(1024):
        signer = SigningKey.generate()
        pubkey = base58.b58encode(bytes(signer.verify_key)).decode()
        accounts[pubkey] = dict(balance=10_000_000_000_000, owner="1"*32, data="", executable=False)
        payers.append(dict(publicKey=pubkey, secretKey=list(bytes(signer) + bytes(signer.verify_key))))
    (keys / "payers.json").write_text(json.dumps(dict(payers=payers)))
    (keys / "accounts.json").write_text(json.dumps(accounts))
    common.extend(["--primordial-accounts-file", keys / "accounts.json"])
    for target in SLOTS:
        tick_us = target * 1000 // TICKS
        assert tick_us * TICKS == target * 1000
        ledger = output / str(target)
        report = subprocess.check_output([*common, "--ledger", ledger, "--target-tick-duration", str(tick_us)], text=True)
        match = re.search(r"^Target tick duration: ([\d.]+)(µs|ms)$", report, re.M)
        if not match or Decimal(match[1]) * (1000 if match[2] == "ms" else 1) != tick_us:
            raise ValueError(f"unexpected genesis timing for {target} ms")
        if f"Ticks per slot: {TICKS}" not in report.splitlines():
            raise ValueError("unexpected ticks per slot")
        (ledger / "report.txt").write_text(report)
    manifest = {name:hashlib.file_digest((binary/name).open("rb"), "sha256").hexdigest()
                for name in ("agave-validator", "solana-keygen", "solana-genesis")}
    (output / "manifest.json").write_text(json.dumps(dict(stock_binaries=manifest,
        slot_targets_ms=SLOTS, ticks_per_slot=TICKS, creation_time=created),indent=2)+"\n")


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary",type=Path)
    p.add_argument("output",type=Path)
    args=p.parse_args()
    create(args.binary.resolve(),args.output.resolve())
