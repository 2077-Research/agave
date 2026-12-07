"""Observe Anza transfers through the same ingress RPC for each topology."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
from queue import SimpleQueue, Empty
import re
import subprocess
import threading
import time
import urllib.request


def rpc(url, method, *params):
    data = json.dumps(dict(jsonrpc="2.0",id=1,method=method,params=params)).encode()
    req = urllib.request.Request(url, data, {"Content-Type":"application/json"})
    with urllib.request.urlopen(req, timeout=8) as response:
        body = json.load(response)
    if "error" in body:
        raise ValueError(body["error"])
    return body["result"]


def save(path, payload):
    path.write_text(json.dumps(payload,indent=2)+"\n")


def discover(url, peers):
    last = None
    for _ in range(160):
        try:
            rows = rpc(url, "getClusterNodes")
            if set(peers) <= {r["gossip"] for r in rows}:
                ingress = next(r for r in rows if r["gossip"] == peers[0])
                votes = rpc(url, "getVoteAccounts")
                members = {v['nodePubkey']:v['activatedStake'] for group in votes.values() for v in group}
                stake = [members.get(r['pubkey']) for r in rows if r['gossip'] in peers]
                if len(stake)==4 and stake[0] and len(set(stake))==1 and ingress["tpuQuic"]:
                    return ingress, members
            last = [r.get("gossip") for r in rows]
        except (OSError, ValueError) as exc:
            last = exc
        time.sleep(.25)
    raise RuntimeError(f"four equally staked validators did not become visible: {last}")


def quantiles(values):
    a = sorted(values)
    return dict(n=len(a), **{k:a[math.ceil(len(a)*q)-1] if a else None
                for k,q in (("p50",.5),("p95",.95),("p99",.99),("p999",.999))})


def observe(args):
    out = args.output
    out.mkdir(mode=0o700)
    host, port = args.peers[0].split(":")
    url = f"http://{host}:{int(port)+4}"
    _, stake = discover(url, args.peers)
    genesis = rpc(url,"getGenesisHash")
    if args.genesis and ("Genesis hash: "+genesis) not in args.genesis.read_text().splitlines():
        raise RuntimeError("validator RPC genesis differs from the expected slot profile")
    # Permit the same boot period on a chain that cannot yet advance its root.
    until = time.monotonic()+10
    while rpc(url,"getSlot",{"commitment":"finalized"}) < 4 and time.monotonic()<until:
        time.sleep(.2)
    cmd = [str(args.binary), "-u",url,"read-accounts-run","--accounts-file",str(args.payers),
           "--duration",str(args.warmup+args.seconds+4),"--staked-identity-file",str(args.identity),
           "--num-send-instructions-per-tx","1","--transfer-tx-cu-budget","600","--send-fanout","1",
           "ws-leader-tracker"]
    save(out/"parameters.json", dict(argv=cmd, peers=args.peers, stake=stake, genesis=genesis,
         seconds=args.seconds, warmup=args.warmup, drain=args.drain, sample_probability=1/1024))
    events = SimpleQueue()
    generation_finished = threading.Event()
    client_cleanup_timeout = False
    samples, pending, roots, errors = {}, {}, [], []
    def read(stream):
        with (out/"generator.log").open("w", buffering=1) as log:
            for line in stream:
                log.write(line)
                if "Transaction generator is stopping: duration reached." in line:
                    generation_finished.set()
                elif line.startswith("BENCH_START "):
                    events.put((None, int(line.split()[1])))
                elif line.startswith("BENCH_SAMPLE "):
                    _, ns, sig = line.split()
                    events.put((sig, int(ns)))
    clock = lambda: time.time_ns()-time.monotonic_ns()
    offset = clock()
    begin = time.monotonic()
    root = lambda:rpc(url,"getSlot",{"commitment":"finalized"})
    start = end = None
    last_tips = None
    last_query = 0
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,text=True,
                          env=os.environ | {"RUST_LOG":"info"}) as proc:
        reader = threading.Thread(target=read,args=(proc.stdout,),daemon=True)
        reader.start()
        try:
            while True:
                while True:
                    try:
                        sig, ns = events.get_nowait()
                    except Empty:
                        break
                    if sig is None:
                        start = (ns-offset)/1e9 + args.warmup
                        end = start + args.seconds
                    elif sig not in samples:
                        row = dict(signature=sig, sent_ns=ns-offset)
                        samples[sig] = pending[sig] = row
                now = time.monotonic()
                if start is None and now-begin>=35:
                    raise TimeoutError("Anza generator did not begin the workload")
                try:
                    slot = root()
                    roots.append([time.monotonic_ns(),slot])
                    tips = (slot,rpc(url,"getSlot",{"commitment":"confirmed"}))
                    active = list(pending) if tips!=last_tips or now-last_query>=.5 else []
                    if active:
                        last_tips, last_query = tips, now
                    for idx in range(0,len(active),256):
                        part = active[idx:idx+256]
                        states=rpc(url,"getSignatureStatuses",part)["value"]
                        ts = time.monotonic_ns()
                        for sig,s in zip(part,states,strict=True):
                            if s is None:
                                continue
                            row = pending[sig]
                            c = s["confirmationStatus"]
                            if s["err"] is not None:
                                if c == "finalized":
                                    row["err"] = s["err"]
                                    del pending[sig]
                                continue
                            if c in ("confirmed","finalized"):
                                row.setdefault("confirmed_ns",ts)
                            if c == "finalized":
                                row.update(finalized_ns=ts,slot=s["slot"])
                                del pending[sig]
                except (ValueError,OSError) as e:
                    errors.append(str(e))
                if end is not None and now>=end+args.drain:
                    break
                if proc.poll() is not None and now-begin<args.warmup+args.seconds:
                    raise RuntimeError(f"generator exited early ({proc.returncode}), see {out}/generator.log")
                time.sleep(.04)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                # On a stalled chain the stock blockhash updater can outlive generation.
                if not generation_finished.is_set():
                    raise
                proc.kill()
                proc.wait()
                client_cleanup_timeout = True
            if proc.returncode and not client_cleanup_timeout:
                raise RuntimeError(f"generator exited {proc.returncode}")
        finally:
            if proc.poll() is None:
                proc.kill()
            reader.join(3)
            save(out/"roots.json",roots)
            save(out/"samples.json",list(samples.values()))
            save(out/"rpc-errors.json",errors)
    if abs(clock()-offset)>10_000_000:
        raise RuntimeError("client clock offset changed by over 10 ms")
    lo = next((r for r in roots if r[0]>=start*1e9),None)
    hi = next((r for r in roots if r[0]>=end*1e9),None)
    if not lo or not hi or hi[0]<=lo[0] or max(lo[0]-start*1e9,hi[0]-end*1e9)>2e9:
        raise RuntimeError("RPC could not bracket measurement window")
    if not generation_finished.is_set():
        raise RuntimeError("missing upstream end-of-generation event")
    save(out/"window.json",dict(start=lo,end=hi,client_cleanup_timeout=client_cleanup_timeout))
    payers = {k["publicKey"] for k in json.loads(args.payers.read_text())["payers"]}
    counts = count_finalized_blocks(url, lo[1], hi[1], payers)
    finish(out,counts,lo,hi,client_cleanup_timeout)


def count_finalized_blocks(url, start_root, end_root, payers):
    if end_root == start_root:
        return []
    if end_root < start_root:
        raise RuntimeError(f"finalized root moved backward from {start_root} to {end_root}")

    # The RPC commitment cache and transaction history may lag the observed root.
    for attempt in range(36):
        try:
            slots = rpc(url, "getBlocks", start_root + 1, end_root,
                        {"commitment": "finalized", "minContextSlot": end_root})
            if not slots or slots[-1] != end_root:
                raise RuntimeError(f"finalized block list does not reach ending root {end_root}")
            rpc(url, "getBlock", end_root,
                {"commitment": "finalized", "transactionDetails": "none", "rewards": False})
            break
        except ValueError as error:
            details = error.args[0] if error.args else None
            if attempt == 35 or not isinstance(details, dict) or details.get("code") not in (-32014, -32016):
                raise
            time.sleep(1)

    def count(slot):
        block = rpc(url, "getBlock", slot, dict(commitment="finalized", encoding="json",
                    transactionDetails="accounts", rewards=False, maxSupportedTransactionVersion=0))
        if block is None:
            raise RuntimeError(f"finalized block {slot} is unavailable")
        ok = failed = 0
        for item in block["transactions"]:
            if item["transaction"]["accountKeys"][0]["pubkey"] in payers:
                if item["meta"]["err"] is None:
                    ok += 1
                else:
                    failed += 1
        return dict(slot=slot, parent_slot=block["parentSlot"], blockhash=block["blockhash"],
                    transactions=len(block["transactions"]), ok=ok, failed=failed)

    with ThreadPoolExecutor(max_workers=3) as pool:
        counts = list(pool.map(count, slots))
    parent = start_root
    for block in counts:
        slot = block["slot"]
        if slot <= parent or block["parent_slot"] != parent:
            raise RuntimeError(f"finalized block {slot} has parent {block['parent_slot']}, expected {parent}")
        parent = slot
    return counts


def finish(out,counts,lo,hi,client_cleanup_timeout,*,count_source="rpc"):
    elapsed = (hi[0]-lo[0])/1e9
    roots=json.loads((out/"roots.json").read_text())
    samples=json.loads((out/"samples.json").read_text())
    errors=json.loads((out/"rpc-errors.json").read_text())
    slots=[b["slot"] for b in counts]
    save(out/"blocks.json",counts)
    work = [r for r in samples if lo[0]<=r["sent_ns"]<hi[0]]
    timing = [r[0] for r in roots if lo[0]<=r[0]<=hi[0]]
    sent = re.findall(r"transaction-bench-network .*?successfully_sent=(\d+)i",(out/"generator.log").read_text())
    result=dict(seconds=elapsed,window_start_ns=lo[0],window_end_ns=hi[0],root_start=lo[1],root_end=hi[1],finalized_blocks=len(slots),
        effective_block_ms=1000*elapsed/len(slots) if slots else None,successful_transfers=sum(b["ok"] for b in counts),
        failed_transfers=sum(b["failed"] for b in counts),dispatch_samples=len(work),
        sample_errors=sum("err" in r for r in work),rpc_errors=len(errors),
        reported_quic_sends_full_run=sum(map(int,sent)),client_cleanup_timeout=client_cleanup_timeout,
        count_source=count_source,
        rpc_poll_interval_ms=quantiles([(b-a)/1e6 for a,b in zip(timing,timing[1:])]))
    result["successful_finalized_tps"]=result["successful_transfers"]/elapsed
    for stage in ("confirmed","finalized"):
        key = stage+"_ns"
        result[stage+"_ms"] = quantiles([(r[key]-r["sent_ns"])/1e6 for r in work if key in r])
    if not work:
        result["measurement_status"]="no sampled dispatch in window"
    summary = out / "summary.json"
    pending_summary = summary.with_suffix(".json.tmp")
    save(pending_summary, result)
    pending_summary.replace(summary)
    print(json.dumps(result),flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("binary","payers","identity","output"):
        p.add_argument(name,type=lambda s: Path(s).resolve())
    p.add_argument("peers",nargs=4)
    p.add_argument("--genesis",type=Path,help="genesis report for the selected target")
    p.add_argument("--seconds",type=int,default=60)
    p.add_argument("--warmup",type=int,default=8)
    p.add_argument("--drain",type=int,default=10)
    observe(p.parse_args())
