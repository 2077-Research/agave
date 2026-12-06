"""Start an unmodified validator from a fresh copy of the chosen genesis."""
import argparse
import os
from pathlib import Path
import shutil


def start(binary, genesis, keys, directory, peer, entrypoint):
    directory.mkdir(mode=0o700)
    ledger = directory / "ledger"
    ledger.mkdir()
    for name in ("genesis.bin", "genesis.tar.bz2"):
        shutil.copyfile(genesis / name, ledger / name)
    shutil.copytree(genesis / "rocksdb", ledger / "rocksdb")  # Includes slot zero's entries.
    host, port = peer.split(":")
    base = int(port)
    command = [binary, "--ledger", ledger, "--identity", keys / "identity.json",
               "--vote-account", keys / "vote.json", "--bind-address", host,
               "--gossip-port", str(base), "--dynamic-port-range", f"{base+10}-{base+65}",
               "--rpc-port", str(base+4), "--rpc-bind-address", host,
               "--no-xdp", "--allow-private-addr", "--full-rpc-api", "--no-genesis-fetch",
               "--no-snapshot-fetch", "--no-snapshots", "--no-os-network-limits-test",
               "--no-port-check", "--log", "-"]
    if peer == entrypoint:
        command.append("--enable-rpc-transaction-history")
    else:
        command.extend(["--entrypoint", entrypoint])
    os.execv(binary, command)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "genesis", "keys", "directory"):
        p.add_argument(name, type=lambda s: Path(s).resolve())
    p.add_argument("peer")
    p.add_argument("entrypoint")
    start(**vars(p.parse_args()))
