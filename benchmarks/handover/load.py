"""Offer unpaced signed system transfers while independent Agave clients verify receipts."""
import argparse
import asyncio
import base64
from concurrent.futures import ProcessPoolExecutor
import http.client
import json
import multiprocessing
from pathlib import Path
import shutil
import socket
import time

import base58
from nacl.signing import SigningKey
from cluster import HERE, address, watch_proofs
from load_report import report
from standalone import rpc, sign_transfer


def send(worker, pairs, endpoint, start, stop, batch, output, initial_hash):
    keys = [(SigningKey(bytes.fromhex(key)), bytes.fromhex(recipient)) for key, recipient in pairs]
    connection = http.client.HTTPConnection(endpoint, timeout=5)
    blockhash = base58.b58decode(initial_hash)
    refreshed = start
    seq = 0
    options = {"encoding": "base64", "skipPreflight": True}
    with (output / f"sender-{worker}.tsv").open("x") as trace:
        time.sleep(max(0, (start - time.monotonic_ns()) / 1e9))
        try:
            while time.monotonic_ns() < stop:
                if time.monotonic_ns() - refreshed > 2_000_000_000:
                    try:
                        value = rpc("http://"+endpoint, "getLatestBlockhash", [{"commitment":"confirmed"}])
                        blockhash = base58.b58decode(value["value"]["blockhash"])
                    except (OSError, ValueError, http.client.HTTPException) as error:
                        print(f"worker {worker} blockhash refresh: {error}", flush=True)
                    refreshed = time.monotonic_ns()
                signed, requests = [], []
                for i in range(batch):
                    payer, recipient = keys[seq % len(keys)]
                    sig, raw = sign_transfer(payer, recipient, blockhash, 1 + seq // len(keys))
                    signed.append(sig)
                    requests.append(dict(jsonrpc="2.0", id=i, method="sendTransaction",
                                         params=[base64.b64encode(raw).decode(), options]))
                    seq += 1
                body = json.dumps(requests, separators=(",", ":"))
                when = time.monotonic_ns()
                if when >= stop:
                    break
                try:
                    connection.request("POST", "/", body, {"Content-Type":"application/json"})
                    response = connection.getresponse()
                    data = response.read()
                    if response.status != 200:
                        raise OSError(f"HTTP {response.status}")
                except (OSError, http.client.HTTPException) as error:
                    # A transport error leaves submission ambiguous. Count the
                    # attempt and keep any later proof, without resending it.
                    connection.close()
                    states = [f"unknown:{type(error).__name__}"] * len(signed)
                else:
                    replies = json.loads(data)
                    if not isinstance(replies, list) or len(replies) != len(signed):
                        raise RuntimeError(f"invalid batch RPC response: {str(replies)[:200]}")
                    states = [None] * len(signed)
                    for reply in replies:
                        i = reply["id"]
                        if type(i) is not int or not 0 <= i < len(states) or states[i] is not None:
                            raise ValueError("invalid RPC response ID")
                        if "error" in reply:
                            states[i] = f"rejected:{reply['error']['code']}"
                        elif reply.get("result") == signed[i]:
                            states[i] = "ack"
                        else:
                            raise ValueError("RPC returned a different transaction signature")
                ack_time = time.monotonic_ns()
                for sig, state in zip(signed, states):
                    trace.write(f"{when}\t{ack_time}\t{sig}\t{state}\n")
        finally:
            connection.close()


async def observe(process, stage, output, ready):
    verified = executed = None
    with (output / f"{stage}.tsv").open("x") as trace:
        while line := await process.stdout.readline():
            now = time.monotonic_ns()
            row = line.decode().strip()
            if row.startswith("HEAD "):
                verified = executed = None
            elif row.startswith(("ARRIVED ", "CERT ", "VERIFIED ", "EXECUTED ")):
                now = int(row.rsplit(" ", 1)[1])
                if row.startswith("VERIFIED "):
                    verified, executed = now, None
                elif row.startswith("EXECUTED "):
                    executed = now
            elif row.startswith(("SOFT_FINALIZED ", "HARD_FINALIZED ")) and verified is not None:
                now = verified
            elif row.startswith("LOCALLY_VERIFIED ") and executed is not None:
                now = executed
            trace.write(f"{now}\t{row}\n")
            if row.startswith("HEAD "):
                ready.set()
    raise RuntimeError(f"{stage} verifier exited with status {await process.wait()}")


async def run(args):
    root = args.directory.resolve()
    output = args.output.resolve()
    config = json.loads((root / "workload.json").read_text())
    roster = json.loads((root / "peers.json").read_text())
    pairs = json.loads((root / "load-accounts.json").read_text())
    if not (1 <= args.workers <= len(pairs) and 1 <= args.rpc_batch and
            args.warmup >= 0 and args.seconds > 0 and args.drain >= 0 and args.window_seconds > 0):
        raise ValueError("check workers, RPC batch size and window lengths")
    output.mkdir()
    manifest = HERE / "manifest.json"
    if manifest.exists():
        shutil.copy2(manifest, output / "manifest.json")
    stages = ("primary", "hard") if "wan" in roster else ("native",)
    watchers, senders, readers = [], [], []
    pool = ProcessPoolExecutor(args.workers, mp_context=multiprocessing.get_context("spawn"))
    try:
        readiness = []
        hard = stages[-1]
        readers_to_start = [(stage, stage, stage == "primary") for stage in (*stages, "receipt")]
        readers_to_start.append((hard, hard + "-replay", True))
        for stage, trace, replay in readers_to_start:
            p = await watch_proofs(root, roster, stage, output / ("verify-"+trace), blocks=True, replay=replay)
            watchers.append(p)
            ready = asyncio.Event()
            readiness.append(ready.wait())
            readers.append(asyncio.create_task(observe(p, trace, output, ready)))
        async def guard(job):
            done, _ = await asyncio.wait([job, *readers], return_when=asyncio.FIRST_COMPLETED)
            for reader in readers:
                if reader in done:
                    reader.result()
            return await job
        await asyncio.wait_for(guard(asyncio.gather(*readiness)), args.startup_timeout)
        endpoint = address(roster["primary"][0], 4)
        latest = await asyncio.to_thread(rpc, "http://"+endpoint, "getLatestBlockhash", [{"commitment":"confirmed"}])
        start = time.monotonic_ns() + 1_000_000_000
        measure = start + int(args.warmup * 1e9)
        stop = measure + int(args.seconds * 1e9)
        end = stop + int(args.drain * 1e9)
        params = {**config, "peers":roster, "client":socket.gethostname(), "workers":args.workers,
                  "rpc_batch":args.rpc_batch, "warmup_start":start, "window_seconds":args.window_seconds, "measure_start":measure,
                  "measure_stop":stop, "drain_stop":end, "receipt_profile":"verified certificate and transaction inclusion",
                  "independent_replay":True, "throughput_cohort":"measured submissions",
                  "clock":"client CLOCK_MONOTONIC, nanoseconds"}
        (output / "parameters.json").write_text(json.dumps(params, indent=2)+"\n")
        loop = asyncio.get_running_loop()
        for worker in range(args.workers):
            senders.append(loop.run_in_executor(pool, send, worker, pairs[worker::args.workers],
                endpoint, start, stop, args.rpc_batch, output, latest["value"]["blockhash"]))
        await guard(asyncio.gather(*senders))
        await guard(asyncio.create_task(asyncio.sleep(max(0, (end-time.monotonic_ns()) / 1e9))))
    finally:
        for r in readers:
            r.cancel()
        await asyncio.gather(*readers, return_exceptions=True)
        for p in watchers:
            if p.returncode is None:
                p.terminate()
        # Continue draining subprocess pipes during shutdown after cancelling readers.
        await asyncio.gather(*(p.communicate() for p in watchers))
        pool.shutdown(wait=True, cancel_futures=True)
    summary = report(output)
    print(json.dumps(summary["headline"], indent=2), flush=True)
    if not summary["verified_through_drain"] or not summary["source_blocks"]["hard_through_drain"]:
        raise RuntimeError("no hard verified workload or source block evidence by the drain deadline")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="generated client directory")
    parser.add_argument("output", type=Path, help="fresh trace directory")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--rpc-batch", type=int, default=32, help="independent sendTransaction calls per HTTP request")
    parser.add_argument("--warmup", type=float, default=30)
    parser.add_argument("--seconds", type=float, default=300)
    parser.add_argument("--drain", type=float, default=120)
    parser.add_argument("--window-seconds", type=int, default=10)
    parser.add_argument("--startup-timeout", type=float, default=180)
    asyncio.run(run(parser.parse_args()))
