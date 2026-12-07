"""Launch four pinned Agave validators and check a native transfer on a private devnet."""
import argparse
import base64
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import time
import urllib.request

import base58
from nacl.signing import SigningKey

HERE=Path(__file__).resolve().parent
BIN=HERE/"native" if (HERE/"native").is_dir() else HERE.parent/"build/agave-hosts/native"


def rpc(url,method,params):
    request=urllib.request.Request(url,data=json.dumps(dict(jsonrpc="2.0",id=1,method=method,params=params)).encode(),
                                   headers={"Content-Type":"application/json"})
    with urllib.request.urlopen(request,timeout=3) as response:
        msg=json.load(response)
    if "error" in msg: raise ValueError(msg["error"])
    return msg["result"]


def transfer(key,recipient,blockhash):
    signing=SigningKey(bytes(json.loads(key.read_text())[:32]))
    return sign_transfer(signing,recipient,base58.b58decode(blockhash),1_000_000)


def sign_transfer(signing,recipient,blockhash,lamports):
    # Legacy Solana SystemProgram::Transfer. Signer, writable recipient, read-only program.
    accounts=bytes(signing.verify_key)+recipient+bytes(32)
    instruction=bytes([2,2,0,1,12])+struct.pack("<IQ",2,lamports)
    message=bytes([1,0,1,3])+accounts+blockhash+bytes([1])+instruction
    signature=signing.sign(message).signature
    return base58.b58encode(signature).decode(),bytes([1])+signature+message


def create(work,weights=(1,1,1,1),stake_reserve=None,load_accounts=0,hashes_per_tick=None,slot_ms=300,
           fixture_seed=None):
    client=work/"client"
    client.mkdir()
    def key(path):
        subprocess.run([BIN/"solana-keygen","new","--no-bip39-passphrase","--silent","--outfile",path],
                       stdout=subprocess.DEVNULL,check=True)
    key(client/"faucet.json")
    genesis=[BIN/"solana-genesis","--cluster-type","development","--ledger",work/"genesis","--slots-per-epoch","8192",
             "--faucet-pubkey",client/"faucet.json","--faucet-lamports","100000000000000"]
    if slot_ms == 20:
        # This pinned solana-genesis parses --target-tick-duration in microseconds.
        # 32 ticks express 20 ms exactly with its integer-microsecond argument.
        genesis.extend(["--ticks-per-slot","32","--target-tick-duration","625"])
    elif slot_ms != 300:
        raise ValueError("unsupported Agave slot target")
    if hashes_per_tick is not None:
        genesis.extend(["--hashes-per-tick",str(hashes_per_tick)])
    if load_accounts:
        # Each independent pair exists before timing. No funding transaction or
        # shared faucet account can serialize the measured transfers.
        pairs = []
        accounts = {}
        for _ in range(load_accounts):
            payer = SigningKey.generate()
            recipient = SigningKey.generate().verify_key
            pairs.append([payer.encode().hex(), bytes(recipient).hex()])
            for pubkey in (payer.verify_key, recipient):
                accounts[base58.b58encode(bytes(pubkey)).decode()] = dict(
                    balance=10_000_000_000_000, owner="1"*32, data="", executable=False)
        (client/"load-accounts.json").write_text(json.dumps(pairs))
        initial = work/"load-genesis.json"
        initial.write_text(json.dumps(accounts))
        genesis.extend(["--primordial-accounts-file",initial])
    validators=[]
    for i,weight in enumerate(weights):
        node=work/str(i);node.mkdir()
        keys=[node/(k+".json") for k in ("identity","vote","stake")]
        for path in keys:
            if fixture_seed is None:
                key(path)
            else:
                seed = hashlib.sha256(f"agave-loopback:{fixture_seed}:{i}:{path.stem}".encode()).digest()
                signing = SigningKey(seed)
                path.write_text(json.dumps(list(seed + bytes(signing.verify_key))))
        bls=subprocess.check_output([BIN/"solana-keygen","bls-pubkey",keys[0]],text=True).strip()
        if stake_reserve is None or i==0:
            genesis.extend(["--bootstrap-validator",*keys,"--bootstrap-validator-bls-pubkey",bls])
        if stake_reserve is not None:
            # solana-genesis subtracts the rent reserve before delegating. One unit
            # here is the effective delegation of the stock 0.5 SOL bootstrap account.
            stake=stake_reserve+weight*(500_000_000-stake_reserve)
            if i==0:
                genesis.extend(["--bootstrap-validator-stake-lamports",str(stake)])
            else:
                pubkeys=[subprocess.check_output([BIN/"solana-keygen","pubkey",key],text=True).strip() for key in keys]
                validators.append(dict(zip(("identity_account","vote_account","stake_account"),pubkeys))|
                                  dict(bls_pubkey=bls,stake_lamports=stake,balance_lamports=500_000_000_000))
    if validators:
        accounts=work/"validators.json"
        accounts.write_text(json.dumps({"validator_accounts":validators}))
        genesis.extend(["--validator-accounts-file",accounts])
    result = subprocess.run(genesis, check=True, stdout=subprocess.PIPE, text=True)
    (client/"genesis.txt").write_text(result.stdout)
    ticks, duration = (32, "625µs") if slot_ms == 20 else (64, "4.6875ms")
    expected = (f"Ticks per slot: {ticks}", f"Target tick duration: {duration}", "Hashes per tick: None")
    if not all(line in result.stdout.splitlines() for line in expected):
        raise ValueError(f"native Alpenglow genesis did not report the requested {slot_ms} ms pacing")
    for i in range(len(weights)): shutil.copytree(work/"genesis",work/str(i)/"ledger")


def run(args):
    args.output=args.output.resolve()
    args.output.mkdir(parents=True)
    with tempfile.TemporaryDirectory(dir=args.output) as tmp, ExitStack() as stack:
        work=Path(tmp)
        create(work)
        processes=[]
        try:
            for i in range(4):
                node=work/str(i)
                port=31000+i*100
                cmd=[BIN/"agave-validator","--ledger","ledger","--identity","identity.json","--vote-account","vote.json",
                     "--bind-address","127.0.0.1","--gossip-port",str(port),
                     "--dynamic-port-range",f"{port+10}-{port+65}","--rpc-port",str(port+4),"--rpc-bind-address","127.0.0.1",
                     "--no-xdp","--allow-private-addr","--full-rpc-api","--no-genesis-fetch","--no-snapshot-fetch","--no-snapshots",
                     "--no-os-network-limits-test","--no-port-check","--log","-"]
                if i: cmd+=["--entrypoint","127.0.0.1:31000"]
                log=stack.enter_context((args.output/f"validator-{i}.log").open("xb"))
                processes.append(subprocess.Popen(cmd,cwd=node,stdin=subprocess.DEVNULL,stdout=log,stderr=log,
                    env=os.environ|{"SOLANA_RAYON_THREADS":"2","TOKIO_WORKER_THREADS":"2"}))
                if i == 0:
                    # Peers query this native entrypoint for their advertised address.
                    deadline = time.monotonic() + 60
                    while processes[0].poll() is None:
                        try:
                            with socket.create_connection(("127.0.0.1", port), timeout=.2):
                                break
                        except OSError:
                            if time.monotonic() >= deadline:
                                raise TimeoutError("Agave entrypoint startup")
                            time.sleep(.1)
            url="http://127.0.0.1:31004"
            def until(query,stage):
                start=time.monotonic()
                last=None
                while time.monotonic()-start<120:
                    for i,p in enumerate(active):
                        if p.poll() is not None: raise RuntimeError(f"validator {i} exited, see {args.output}")
                    try:
                        result=query()
                        if result: return result
                    except (OSError,ValueError) as e: last=e
                    time.sleep(.25)
                raise TimeoutError(f"{stage}: {last}")
            active=processes
            until(lambda:rpc(url,"getSlot",[{"commitment":"finalized"}])>6,"native finalized slots")
            if args.offline_voter:
                processes[3].terminate()
                processes[3].wait(timeout=10)
                active=processes[:3]
                root=rpc(url,"getSlot",[{"commitment":"finalized"}])
                (args.output/"cut.json").write_text(json.dumps({"stopped_voter":3,"root":root,"monotonic_ns":time.monotonic_ns()})+"\n")
            blockhash=rpc(url,"getLatestBlockhash",[{"commitment":"finalized"}])["value"]["blockhash"]
            recipient=bytes(SigningKey.generate().verify_key)
            sig,raw=transfer(work/"client/faucet.json",recipient,blockhash)
            returned=rpc(url,"sendTransaction",[base64.b64encode(raw).decode(),{"encoding":"base64","preflightCommitment":"confirmed"}])
            if returned!=sig: raise ValueError("RPC returned a different signature")
            def receipt():
                status=rpc(url,"getSignatureStatuses",[[sig]])["value"][0]
                if not status or status["confirmationStatus"] != "finalized":
                    return None
                if status["err"] is not None:
                    raise RuntimeError(status["err"])
                return status
            result=until(receipt,"finalized transfer")
            balance=rpc(url,"getBalance",[base58.b58encode(recipient).decode(),{"commitment":"finalized"}])["value"]
            if balance!=1_000_000: raise ValueError("unexpected recipient balance")
            (args.output/"receipt.json").write_text(json.dumps(dict(signature=sig,rpc_status=result,balance=balance),indent=2)+"\n")
            print("Native RPC finalized the transfer and the recipient balance matched.",flush=True)
        finally:
            if (args.output/"cut.json").exists():
                try:
                    root=rpc(url,"getSlot",[{"commitment":"finalized"}])
                    (args.output/"last-root.json").write_text(json.dumps({"root":root})+"\n")
                except (OSError, ValueError):pass
            for p in processes:
                if p.poll() is None: p.send_signal(signal.SIGTERM)
            for p in processes:
                try: p.wait(timeout=8)
                except subprocess.TimeoutExpired: p.kill();p.wait()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    parser.add_argument("--offline-voter",action="store_true",help="stop the fourth native voter before submitting the transfer")
    run(parser.parse_args())
