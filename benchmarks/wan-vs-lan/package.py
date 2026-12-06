"""Build a stock-only deployment bundle with public genesis data and no signing keys."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from genesis import SLOTS

HERE = Path(__file__).resolve().parent


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()


def package(validator, client, genesis, output, block_count=None):
    if sha(validator) != json.loads((genesis / "manifest.json").read_text())["stock_binaries"]["agave-validator"]:
        raise ValueError("validator differs from the build used to prepare genesis")
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        root = Path(tmp)
        for src,name in ((validator,"agave-validator"),(client,"solana-transaction-bench"),
                         (HERE/"observe.py","observe.py"),(HERE/"node.py","node.py")):
            shutil.copy(src,root/name)
        if block_count is not None:
            shutil.copy(block_count, root / "block-count")
        for slot in SLOTS:
            dest=root/"genesis"/str(slot)
            dest.mkdir(parents=True)
            for name in ("genesis.bin","genesis.tar.bz2","report.txt"):
                shutil.copy(genesis/str(slot)/name,dest/name)
            shutil.copytree(genesis/str(slot)/"rocksdb",dest/"rocksdb")
        files = sorted(p for p in root.rglob("*") if p.is_file())
        (root/"sha256.txt").write_text("".join(f"{sha(p)}  {p.relative_to(root)}\n" for p in files))
        subprocess.run(["tar","-czf",output,"-C",root,"."],check=True)
    print(sha(output),output)


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("validator","client","genesis","output"):
        p.add_argument(name,type=lambda s:Path(s).resolve())
    p.add_argument("--block-count", type=Path, help="include the stopped-ledger reader")
    package(**vars(p.parse_args()))
