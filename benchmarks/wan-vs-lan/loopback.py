"""Run the stock client and observation path on four loopback validators."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent


def run(args):
    args.output.mkdir()
    peers = [f"127.0.0.1:{31000+100*i}" for i in range(4)]
    children = []
    with ExitStack() as files:
        try:
            for i, peer in enumerate(peers):
                logfile = files.enter_context((args.output / f"validator-{i}.log").open("w"))
                cmd = [sys.executable, HERE/"node.py", args.validator, args.genesis/str(args.slot),
                       args.genesis/"keys"/str(i), args.output/str(i), peer, peers[0]]
                children.append(subprocess.Popen(cmd, stdout=logfile, stderr=logfile,
                                env=os.environ | {"SOLANA_RAYON_THREADS":"2", "TOKIO_WORKER_THREADS":"2"}))
                if i == 0:
                    for _ in range(200):
                        if children[0].poll() is not None:
                            raise RuntimeError(f"ingress exited; see {logfile.name}")
                        try:
                            with socket.create_connection(("127.0.0.1",31000),timeout=.2):
                                break
                        except OSError:
                            time.sleep(.1)
                    else:
                        raise TimeoutError("gossip entrypoint")
            subprocess.run([sys.executable, HERE/"observe.py", args.client, args.genesis/"keys/payers.json",
                            args.genesis/"keys/0/identity.json", args.output/"client", *peers,
                            "--seconds",str(args.seconds),"--warmup","3","--drain","4",
                            "--genesis",args.genesis/str(args.slot)/"report.txt"], check=True)
        finally:
            for proc in children:
                if proc.poll() is None:
                    proc.terminate()
            for proc in children:
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("validator","client","genesis","output"):
        p.add_argument(name,type=lambda s: Path(s).resolve())
    p.add_argument("slot",type=int)
    p.add_argument("--seconds",type=int,default=10)
    run(p.parse_args())
