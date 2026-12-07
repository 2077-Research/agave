"""Prepare and launch standalone Agave validators and a network-only transfer verifier."""
import argparse
import asyncio
import base64
import contextlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import tomllib

import base58
from nacl.signing import SigningKey
import standalone

HERE=Path(__file__).resolve().parent
TOOLS=HERE if (HERE/"collision/checkpoint-host").exists() else HERE.parent/"build/agave-host-tools"
PROOF=TOOLS/"collision/checkpoint-host"
OFFER_PORT = 1


def add_profile_options(parser, *, demos=("coordinated", "automatic"), sweep=False):
    parser.add_argument("--demo", choices=demos, help="apply the selected Collision demo defaults")
    parser.add_argument("--batch", type=int, help="maximum source blocks per checkpoint")
    parser.add_argument("--stall-ms", type=int, **({"nargs": "+"} if sweep else {}),
                        help="stall timeout in milliseconds")
    parser.add_argument("--lan-propagation-ms", type=int, help="LAN leader propagation reserve in milliseconds")
    parser.add_argument("--transport", choices=("turbine", "paired"))
    parser.add_argument("--pair-protocol", choices=("quic", "tcp"), default="quic")
    parser.add_argument("--repair-offers", action=argparse.BooleanOptionalAction)
    parser.add_argument("--publish-events", action=argparse.BooleanOptionalAction)
    parser.add_argument("--checkpoint-age-ms", type=int, help="release a short checkpoint after this age")


def resolve_profile(args, *, sweep=False):
    demo = args.demo
    stall = 1000 if demo == "coordinated" else 12000 if demo == "automatic" else 0
    defaults = dict(batch=4 if demo or sweep else 0,
                    stall_ms=([stall] if demo else [12000, 8000, 4000, 2000, 1000]) if sweep else stall,
                    lan_propagation_ms=6 if demo else None,
                    transport="paired" if demo else "turbine", repair_offers=bool(demo),
                    publish_events=bool(demo), checkpoint_age_ms=450 if demo else 0)
    for option, value in defaults.items():
        if getattr(args, option) is None:
            setattr(args, option, value)


def address(peer,offset=0):
    host,p=peer.rsplit(":",1)
    return f"{host}:{int(p)+offset}"


def setup(args, *, limit_offers=False):
    peers=tomllib.loads(args.inventory.read_text())
    if getattr(args,"native_wan",False):
        if args.batch: raise ValueError("--native-wan requires --batch 0")
        peers["primary"]=peers["wan"]
        peers["primary_weights"]=peers.get("wan_weights",[1]*len(peers["wan"]))
    load_accounts=getattr(args,"load_accounts",0)
    paired = getattr(args, "transport", "turbine") == "paired"
    pair_protocol = getattr(args, "pair_protocol", "quic")
    drop_pair = getattr(args, "drop_pair", None)
    checkpoint_age = getattr(args, "checkpoint_age_ms", 0)
    publish_events = getattr(args, "publish_events", False)
    fixture_seed = getattr(args, "seed", None)
    # Pinned solana-clock 4.0.0 default for 300 ms slots. Development genesis
    # otherwise calibrates each tier separately on the roster preparation host.
    slot_ms = getattr(args, "slot_ms", 300)
    reserve = getattr(args, "lan_propagation_ms", None)
    if reserve is not None and (not args.batch or not 0 <= reserve < slot_ms - 6):
        raise ValueError("LAN propagation reserve requires Collision and a positive block production budget")
    hashes_per_tick = "sleep" if slot_ms == 20 else (46_875 if load_accounts else None)
    if load_accounts<0: raise ValueError("--load-accounts must be nonnegative")
    if args.batch<0 or args.stall_ms<0 or (args.stall_ms and not args.batch): raise ValueError("invalid cadence or timeout")
    check_stream = getattr(args, "check_stream", False)
    if check_stream and (args.batch != 4 or args.stall_ms):
        raise ValueError("stream check requires four-block checkpoints and a live primary")
    tiers=["primary","wan"] if args.batch else ["primary"]
    if paired and not args.batch:
        raise ValueError("paired delivery requires checkpoints")
    if checkpoint_age < 0 or (checkpoint_age and not 1 <= args.batch <= 64):
        raise ValueError("adaptive cadence requires a positive age and a batch of 1–64 blocks")
    if publish_events and not args.batch:
        raise ValueError("event publication requires checkpoints")
    used=set()
    weights={}
    for tier in tiers:
        weights[tier]=peers.get(f"{tier}_weights",[1]*len(peers[tier]))
        if not peers[tier] or len(weights[tier])!=len(peers[tier]) or any(
            type(w) is not int or w<=0 for w in weights[tier]
        ):
            raise ValueError(f"{tier} needs one positive stake weight per validator")
        for peer in peers[tier]:
            for i in range(66):
                endpoint=address(peer,i)
                if endpoint in used: raise ValueError(f"overlapping endpoint {endpoint}")
                used.add(endpoint)
    root=args.directory.resolve()
    root.mkdir(mode=0o700)
    client=root/"client";client.mkdir()
    standalone.BIN=TOOLS/"native"
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        work=Path(tmp)
        if args.stall_ms:
            subprocess.run([PROOF,"register",work/"control",*map(str,weights["wan"])],check=True)
            shutil.copyfile(work/"control/committee",client/"committee")
        for tier in tiers:
            group=work/tier;group.mkdir()
            stake_reserve=None
            if len(set(weights[tier]))>1:
                stake_reserve=int(subprocess.check_output([PROOF,"stake-reserve"],text=True))
            standalone.create(group,weights[tier],stake_reserve,load_accounts if tier=="primary" else 0,
                              hashes_per_tick,slot_ms,None if fixture_seed is None else f"{fixture_seed}:{tier}")
            shutil.copyfile(group/"client/genesis.txt", client/f"{tier}-genesis.txt")
            shutil.copytree(group/"genesis",client/tier)
            if tier=="primary": shutil.copyfile(group/"client/faucet.json",client/"sender.json")
            if tier=="primary" and load_accounts:
                shutil.move(group/"client/load-accounts.json",client/"load-accounts.json")
            for i,peer in enumerate(peers[tier]):
                node=root/tier/str(i)
                node.parent.mkdir(exist_ok=True)
                (group/str(i)).rename(node)
                shutil.copytree(group/"genesis",node/"genesis")
                dests=[]
                if tier=="primary" and args.batch:
                    wan=peers["wan"]
                    # Cover every destination even when the two committees differ in size.
                    targets={i%len(wan),(i+1)%len(wan),*range(i,len(wan),len(peers["primary"]))}
                    dests=[address(wan[j],6) for j in sorted(targets)]
                if tier=="wan":
                    shutil.copytree(client/"primary",node/"primary")
                    if args.stall_ms:
                        (node/"control/ballots").mkdir(parents=True)
                        shutil.copyfile(client/"committee",node/"control/committee")
                        shutil.move(work/"control"/f"voter-{i}.key",node/"control")
                spec=dict(receipts=bool((load_accounts or args.batch) and tier=="primary" and i==0),role=tier,index=i,peer=peer,entrypoint=peers[tier][0],push=dests,batch=args.batch,
                          stall_ms=args.stall_ms,ballots=[address(p,7) for p in peers[tier] if p!=peer])
                if checkpoint_age:
                    spec["checkpoint_age_ms"] = checkpoint_age
                if tier == "primary" and reserve is not None:
                    spec["lan_propagation_ms"] = reserve
                if publish_events and tier == "primary":
                    spec["publish_events"] = True
                if check_stream:
                    spec["check_stream"] = True
                (node/"node.json").write_text(json.dumps(spec,indent=2))
    if args.batch:
        if drop_pair is not None and (not paired or not 0 <= drop_pair < len(peers["wan"])):
            raise ValueError("select a WAN voter in paired mode")
        roster=[]
        for i,peer in enumerate(peers["wan"]):
            node=root/"wan"/str(i)
            key=subprocess.check_output([standalone.BIN/"solana-keygen","pubkey",node/"identity.json"],text=True).strip()
            roster.append(f"{key} {weights['wan'][i]} {address(peer,9)}")
        primary_keys = []
        if paired and pair_protocol == "quic":
            primary_keys = [
                subprocess.check_output([standalone.BIN/"solana-keygen", "pubkey",
                                         root/"primary"/str(i)/"identity.json"], text=True).strip()
                for i in range(len(peers["primary"]))
            ]
        for role in tiers:
            for i,peer in enumerate(peers[role]):
                node=root/role/str(i)
                (node/"stream-roster").write_text("\n".join(roster)+"\n")
                spec=json.loads((node/"node.json").read_text())
                spec["originals"]=[address(p,9) for p in peers["wan"]+peers["primary"] if p!=peer]
                if paired:
                    spec["paired"] = True
                    spec["pair_protocol"] = pair_protocol
                    if role == "primary":
                        targets = [(j, address(wan, 2)) for j, wan in enumerate(peers["wan"])
                                   if j % len(peers["primary"]) == i and j != drop_pair]
                        spec["pairs"] = ([f"{roster[j].split()[0]}@{addr}" for j, addr in targets]
                                         if pair_protocol == "quic" else [addr for _, addr in targets])
                    else:
                        if pair_protocol == "quic":
                            spec["pair_source"] = primary_keys[i % len(primary_keys)]
                        if i == drop_pair:
                            # Exercise WAN repair when this direct LAN path is unavailable.
                            spec["originals"] = [address(p, 9) for p in peers["wan"] if p != peer]
                if role=="wan":spec["stream_key"]=roster[i].split()[0]
                if getattr(args, "repair_offers", False):
                    if role == "wan":
                        spec["offer_peers"] = [address(p, OFFER_PORT) for p in peers["wan"] if p != peer]
                        if not limit_offers:
                            spec["offer_sources"] = [address(p, OFFER_PORT) for p in peers["primary"]]
                    elif not limit_offers:
                        spec["serve_offers"] = True
                (node/"node.json").write_text(json.dumps(spec,indent=2))
    (client/"peers.json").write_text(json.dumps({t:peers[t] for t in tiers}))
    demo = getattr(args, "demo", None)
    if demo:
        settings = dict(transport=args.transport, pair_protocol=pair_protocol if paired else None,
                        completed_slot_events=paired, checkpoint_events=publish_events,
                        offer_repair=args.repair_offers,
                        lan_archive_repair=args.repair_offers and not limit_offers,
                        lan_propagation_ms=reserve, wan_propagation_ms=50, completion_ms=6,
                        batch=args.batch, checkpoint_age_ms=checkpoint_age, stall_ms=args.stall_ms,
                        arm_stall=("disabled" if not args.stall_ms else "at_cut" if demo == "coordinated" else "automatic"))
        (client/"demo.json").write_text(json.dumps(settings, indent=2) + "\n")
        print("Collision demo " + json.dumps(settings), file=sys.stderr, flush=True)
    if load_accounts:
        (client/"workload.json").write_text(json.dumps(dict(batch=args.batch, weights=weights,
            native_wan=getattr(args,"native_wan",False), load_accounts=load_accounts, genesis_hashes_argument=hashes_per_tick,hashes_per_tick=None,slot_ms=slot_ms)))


def node(path):
    path=path.resolve();spec=json.loads((path/"node.json").read_text())
    peer=spec["peer"];host,base=peer.rsplit(":",1);base=int(base)
    wan=spec["role"]=="wan"
    runtime="collision" if wan or spec["batch"] else "native"
    args=[TOOLS/runtime/"agave-validator","--ledger","ledger","--identity","identity.json","--vote-account","vote.json",
          "--bind-address",host,"--gossip-port",str(base),"--dynamic-port-range",f"{base+10}-{base+65}",
          "--rpc-port",str(base+4),"--rpc-bind-address",host,"--no-xdp","--allow-private-addr","--full-rpc-api",
          "--no-genesis-fetch","--no-snapshot-fetch","--no-snapshots","--no-os-network-limits-test","--no-port-check","--log","-"]
    if spec["index"]: args+=["--entrypoint",spec["entrypoint"]]
    env=dict(os.environ)
    if not wan and "lan_propagation_ms" in spec:
        env["AGAVE_LAN_PROPAGATION_MS"] = str(spec["lan_propagation_ms"])
    if spec.get("pair_protocol") == "quic":
        env["AGAVE_PAIR_QUIC_KEYPAIR"] = "identity.json"
    if spec.get("serve_offers"):
        env["AGAVE_OFFER_LISTEN"] = address(peer, OFFER_PORT)
    if spec.get("check_stream") and wan:
        env["AGAVE_STREAM_TRACE"]="1"
    if spec.get("receipts"):
        env.update(AGAVE_CERT_LISTEN=address(peer,3),AGAVE_SOURCE_LISTEN=address(peer,9))
    if spec["batch"]:
        env["AGAVE_SOURCE_LISTEN"]=address(peer,9)
        if wan:
            env["AGAVE_SOURCE_PEERS"] = ",".join(spec["originals"])
            if spec.get("paired"):
                env["AGAVE_PAIR_LISTEN"] = address(peer, 2)
                if spec.get("pair_source"):
                    env["AGAVE_PAIR_QUIC_SOURCE"] = spec["pair_source"]
            else:
                env.update(AGAVE_TURBINE_RECEIVE=str(path/"stream-roster"),AGAVE_STREAM_ID=spec["stream_key"])
        elif spec.get("paired"):
            variable = "AGAVE_PAIR_QUIC_PEERS" if spec.get("pair_protocol") == "quic" else "AGAVE_PAIR_PEERS"
            env[variable] = ",".join(spec["pairs"])
            if spec["pairs"]:
                env["AGAVE_PAIR_EVENTS"] = "pair-events.sock"
        else:
            env["AGAVE_TURBINE_PUBLISH"]=str(path/"stream-roster")
    if wan:
        env.update(AGAVE_CHECKPOINT_GENESIS=str(path/"primary"),AGAVE_CHECKPOINT_DIR=str(path),
                   AGAVE_CHECKPOINT_LISTEN=address(peer,6))
        if "offer_peers" in spec:
            env.update(AGAVE_OFFER_LISTEN=address(peer, OFFER_PORT),
                       AGAVE_OFFER_PEERS=",".join(spec["offer_peers"]),
                       AGAVE_OFFER_SOURCES=",".join(spec.get("offer_sources", [])))
        if spec.get("checkpoint_age_ms"):
            env.update(AGAVE_CHECKPOINT_AGE_MS=str(spec["checkpoint_age_ms"]),
                       AGAVE_CHECKPOINT_MAX_BLOCKS=str(spec["batch"]))
        if spec["stall_ms"]:
            env.update(COLLISION_STALL_MS=str(spec["stall_ms"]),COLLISION_VOTER=str(spec["index"]),
                       AGAVE_CONTROL_LISTEN=address(peer,7),AGAVE_CONTROL_PEERS=",".join(spec["ballots"]))
    if spec.get("publish_events"):
        env["AGAVE_CHECKPOINT_EVENTS"] = "checkpoint-events.sock"
    wire_batch = 1 if spec.get("checkpoint_age_ms") else max(1, spec["batch"])
    side=[PROOF,"source",path/"genesis",path/"ledger",path/"proofs",address(peer,8),str(wire_batch),*spec["push"]]
    class PrimaryCut(Exception):
        pass

    def stop(*_):raise KeyboardInterrupt
    def cut(*_):raise PrimaryCut
    signal.signal(signal.SIGTERM,stop)
    if not wan:
        signal.signal(signal.SIGUSR1,cut)
    children=[]
    abrupt = False
    with contextlib.ExitStack() as stack:
        try:
            for name,cmd in [("validator",args),("proofs",side)]:
                log=stack.enter_context((path/(name+".log")).open("ab"))
                if name == "proofs" and spec.get("check_stream") and not wan:
                    while not (path/"release-checkpoints").exists():
                        if children[0].poll() is not None:
                            raise RuntimeError("primary exited before checkpoint release")
                        time.sleep(.05)
                children.append(subprocess.Popen(cmd,cwd=path,env=env,stdout=log,stderr=log,stdin=subprocess.DEVNULL))
            validator, proofs = children
            while validator.poll() is None:
                if proofs is not None and proofs.poll() is not None:
                    print(f"proof publisher exited with status {proofs.returncode} in {path}",
                          file=sys.stderr, flush=True)
                    proofs = None
                time.sleep(.2)
            raise RuntimeError(f"validator exited with status {validator.returncode} in {path}")
        except KeyboardInterrupt:pass
        except PrimaryCut:
            abrupt = True
        finally:
            for p in children:
                if p.poll() is None:
                    p.send_signal(signal.SIGKILL if abrupt else signal.SIGTERM)
            for p in children:
                try:p.wait(timeout=5)
                except subprocess.TimeoutExpired:p.kill();p.wait()
            if abrupt and any(p.returncode != -signal.SIGKILL for p in children):
                raise RuntimeError(f"primary process exited before abrupt cut in {path}")


async def watch_proofs(path,roster,stage,state,recover=False,blocks=False,peer_index=0,
                       proof_peer=None,native_heads=False,replay=False):
    if stage == "receipt":
        peer = roster["primary"][0]
        return await asyncio.create_subprocess_exec(PROOF,"watch-order",path/"primary",state,
                address(peer,3),address(peer,9),stdout=asyncio.subprocess.PIPE)
    wan=stage=="hard"
    peer = roster["wan" if wan else "primary"][peer_index]
    command=[PROOF,"watch-replay" if replay else "watch",path/"primary",state,proof_peer or address(peer,8),stage]
    env=dict(os.environ)
    if wan:
        command.append(path/"wan")
        if recover:command.append(path)
        env["AGAVE_SOURCE_PEERS"]=",".join(address(p,9) for p in roster["wan"])
        if not replay:
            lan = roster["primary"][0]
            env["AGAVE_CLIENT_LAN_CERT"] = address(lan, 3)
            env["AGAVE_CLIENT_LAN_ORIGINAL"] = address(lan, 9)
    if blocks:env["AGAVE_BENCH_BLOCKS"]="1"
    if native_heads:env["AGAVE_TEST_NATIVE_HEADS"]="1"
    if wan and recover:
        env["AGAVE_BENCH_RECOVERY"] = "1"
    return await asyncio.create_subprocess_exec(*command,env=env,stdout=asyncio.subprocess.PIPE)


async def probe_slots(path, seconds):
    """Observe a complete committee even when it never produces its first block."""
    if seconds <= 0:
        raise ValueError("slot probe duration must be positive")
    roster = json.loads((path/"peers.json").read_text())

    async def observe(peers):
        url = "http://" + address(peers[0], 4)
        async def call(method, *params):
            return await asyncio.to_thread(standalone.rpc, url, method, params)
        async with asyncio.timeout(90):
            while True:
                try:
                    nodes = await call("getClusterNodes")
                    if {p for p in peers} <= {n["gossip"] for n in nodes}:
                        break
                except (OSError, ValueError):
                    pass
                await asyncio.sleep(0.25)
        genesis = await call("getGenesisHash")
        samples = []
        start = time.monotonic()
        while True:
            processed, finalized = await asyncio.gather(
                call("getBlockHeight", {"commitment": "processed"}),
                call("getSlot", {"commitment": "finalized"}))
            elapsed = time.monotonic() - start
            samples.append(dict(elapsed_s=elapsed, processed_block_height=processed, finalized_slot=finalized))
            if elapsed >= seconds:
                break
            await asyncio.sleep(min(1, seconds-elapsed))
        return dict(peer=peers[0], genesis_hash=genesis, samples=samples)

    observations = await asyncio.gather(*(observe(peers) for peers in roster.values()))
    print(json.dumps(dict(zip(roster, observations)), indent=2), flush=True)


async def client(path,recover,restart=False,wait_after_takeover=False,show_blocks=False,private_votes=None):
    # Let cancellation unwind the watcher cleanup when the smoke deadline fires.
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    path=path.resolve();roster=json.loads((path/"peers.json").read_text())
    url="http://"+address(roster["primary"][0],4);watchers=[]
    blocks = {}
    native = {}
    authority_times = {}
    recovery_times = {}
    pending = None
    pending_hard = set()
    cut_requested = False
    finality_reader = finality_task = None
    finality_receipts = {}
    async def watch(stage, peer_index=0, proof_peer=None):
        suffix = "-private" if proof_peer else f"-{peer_index}" if peer_index else ""
        audit = recover and stage == "hard"
        p=await watch_proofs(path,roster,stage,path/("verify-"+stage+suffix),recover,
                             blocks=show_blocks or audit,peer_index=peer_index,
                             proof_peer=proof_peer,native_heads=bool(private_votes),replay=True)
        watchers.append(p)
        if audit:
            blocks[p] = {}
            native[p] = {}
        return p
    def send(recipient, lamports=1_000_000):
        blockhash=standalone.rpc(url,"getLatestBlockhash",[{"commitment":"confirmed"}])["value"]["blockhash"]
        payer = SigningKey(bytes(json.loads((path/"sender.json").read_text())[:32]))
        sig,raw = standalone.sign_transfer(payer,recipient,base58.b58decode(blockhash),lamports)
        submitted = standalone.rpc(url,"sendTransaction",[base64.b64encode(raw).decode(),
                                                          {"encoding":"base64","skipPreflight":True}])
        if submitted != sig:
            raise RuntimeError("RPC returned a different transfer signature")
        return sig
    async def wait(p,prefix,signature=None):
        while line:=await p.stdout.readline():
            row=line.decode().strip().split()
            if not row:
                continue
            if recover and row[0] == "TAKEOVER" and not cut_requested:
                raise RuntimeError("WAN takeover occurred before the primary cut")
            if row[:1] in (["COMPACT"],["SOURCE"]) or (show_blocks and row[:1] == ["BLOCK"]):print(*row,flush=True)
            if p in blocks and row[0] == "BLOCK":
                slot, block_id = int(row[2]), row[3]
                if blocks[p].setdefault(slot, block_id) != block_id:
                    raise RuntimeError(f"hard observer verified conflicting block IDs at slot {slot}")
            if p in native and row[0] == "NATIVE":
                slot, block_id = int(row[1]), row[2]
                if native[p].setdefault(slot, block_id) != block_id:
                    raise RuntimeError(f"hard observer verified conflicting native IDs at slot {slot}")
            if row[0] == "AUTHORITY_VERIFIED":
                authority_times[p] = (int(row[1]), row[2], int(row[3]))
            if row[0] == "RECOVERY_READY":
                recovery_times[p] = (int(row[1]), row[2], int(row[3]))
            if p in blocks and row[:2] == ["HARD_FINALIZED", "hard"] and row[3] == pending:
                pending_hard.add(p)
            if row[0] == prefix and (signature is None or row[3] == signature):
                if prefix == "LOCALLY_VERIFIED" and row[4] != "ok":
                    raise RuntimeError("transaction failed: " + " ".join(row))
                return row
        raise RuntimeError(f"proof verifier exited with {await p.wait()}")
    async def receipt(p, signature, *, provisional=False):
        event = "SOFT_FINALIZED" if provisional else "HARD_FINALIZED"
        finality = await wait(p, event, signature)
        if provisional:
            print(*finality, flush=True)
        execution = await wait(p, "LOCALLY_VERIFIED", signature)
        if finality[2] != execution[2]:
            raise RuntimeError(f"different finality and execution slots for {signature}")
        return finality, execution

    async def publish_finality(p):
        while line := await p.stdout.readline():
            if line.startswith(b"HARD_FINALIZED "):
                row = line.decode().split()
                receipt = finality_receipts.setdefault(row[3], asyncio.get_running_loop().create_future())
                if not receipt.done():
                    receipt.set_result(row)
                    print(*row, flush=True)
        raise RuntimeError(f"finality reader exited with {await p.wait()}")

    async def check_finality(signature, slot):
        receipt = finality_receipts.setdefault(signature, asyncio.get_running_loop().create_future())
        done, _ = await asyncio.wait((receipt, finality_task), return_when=asyncio.FIRST_COMPLETED)
        if finality_task in done:
            await finality_task
        if receipt.result()[2] != slot:
            raise RuntimeError(f"different finality and execution slots for {signature}")

    def agreed(rows):
        if any(row != rows[0] for row in rows[1:]):
            raise RuntimeError(f"hard observers disagree: {rows}")
        return rows[0]

    def head(row):
        return dict(slot=int(row[1]), block_id=row[2], recent_blockhash=row[3])

    async def wait_driver():
        if await asyncio.to_thread(sys.stdin.readline) != "continue\n":
            raise RuntimeError("missing confirmation from the fault driver")

    async def stop(p):
        if p.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                p.terminate()
        await p.communicate()

    async def verify_private(signature, source_slot):
        peer = "127.0.0.1:31908"
        state = path/"private-proof"
        ledger = path.parent/"wan/0/ledger"
        collector = await asyncio.create_subprocess_exec(
            PROOF,"private-proof",path/"wan",ledger,private_votes,state,peer,str(source_slot),
            stdout=asyncio.subprocess.PIPE,
        )
        try:
            _, slot, block_id, app_slot, app_id, anchor_slot, anchor_id = await wait(collector,"PRIVATE")
            verifier = await watch("hard",proof_peer=peer)
            try:
                _, executed = await receipt(verifier,signature)
                saved = await wait(verifier,"HEAD")
                if (int(executed[2]) != source_slot or saved[2] != slot
                    or native[verifier].get(int(slot)) != block_id
                    or blocks[verifier].get(int(app_slot)) != app_id):
                    raise RuntimeError("the independently verified private proof has a different head")
            finally:
                await stop(verifier)
        finally:
            await stop(collector)
        return dict(native_slot=int(slot), native_id=block_id, application_slot=int(app_slot),
                    application_id=app_id, funding_slot=source_slot, signature=signature,
                    file=f"{anchor_slot}-{anchor_id}")

    try:
        collision = "wan" in roster
        primary=await watch("primary" if collision else "native")
        indices = range(min(2 if recover else 1, len(roster.get("wan", []))))
        observers = [await watch("hard", i) for i in indices]
        await asyncio.gather(*(wait(p,"HEAD") for p in watchers))
        finality_reader = await watch_proofs(path, roster, "hard" if collision else "native",
                                             path/"verify-finality", recover)
        await wait(finality_reader, "HEAD")
        finality_task = asyncio.create_task(publish_finality(finality_reader))
        funded = SigningKey.generate()
        funding = 10_000_000 if recover else 1_000_000
        sig=send(bytes(funded.verify_key), funding)
        primary_receipt, *hard_receipts = await asyncio.gather(
            receipt(primary, sig, provisional=collision), *(receipt(p, sig) for p in observers))
        for rows in [primary_receipt, *hard_receipts[:1]]:
            print(*rows[1], flush=True)
        await check_finality(sig, primary_receipt[1][2])
        if recover:
            funded_slot = int(agreed(hard_receipts)[1][2])
            funded_id = agreed([blocks[p][funded_slot] for p in observers])
            if int(primary_receipt[1][2]) != funded_slot:
                raise RuntimeError("primary and WAN executed the funding transfer in different blocks")
            private = None
            if private_votes:
                print("Ready to delay votes",flush=True)
                await wait_driver()
                recovery_payer = SigningKey.generate()
                pending = send(bytes(recovery_payer.verify_key), funding)
            else:
                recovery_payer = funded
                pending = send(bytes(SigningKey.generate().verify_key))
            provisional = await wait(primary,"SOFT_FINALIZED",pending)
            print(*provisional,flush=True)
            if private_votes:
                source_slot = int(provisional[2])
                print("PRIVATE FUNDING SLOT",source_slot,flush=True)
                private = await verify_private(pending, source_slot)
                private["funding_recipient"] = base58.b58encode(bytes(recovery_payer.verify_key)).decode()
                (path/"private.json").write_text(json.dumps(private,indent=2)+"\n")
                print("VERIFIED PRIVATE",private["native_slot"],private["native_id"],flush=True)
            print("Ready for primary cut",flush=True)
            if private_votes:
                await wait_driver()
            cut_requested = True
            row = agreed(await asyncio.gather(*(wait(p,"TAKEOVER") for p in observers)))
            takeover = head(row)
            if takeover["slot"] < funded_slot or any(
                blocks[p].get(takeover["slot"]) != takeover["block_id"] for p in observers
            ):
                raise RuntimeError("takeover does not preserve the verified hard checkpoint history")
            pending_observed = agreed([p in pending_hard for p in observers])
            if private and (not pending_observed or any(
                native[p].get(private["native_slot"]) != private["native_id"]
                or blocks[p].get(private["application_slot"]) != private["application_id"] for p in observers
            )):
                raise RuntimeError("the takeover ancestry fails to preserve the client-verified hard checkpoint")
            client_times = {"takeover_verified": time.monotonic_ns()}
            boundary = (takeover["slot"], takeover["block_id"])
            for stage, observations in (("authority_verified", authority_times), ("recovery_ready", recovery_times)):
                if all(p in observations and observations[p][:2] == boundary for p in observers):
                    client_times[stage] = max(observations[p][2] for p in observers)
            print(*row,flush=True)
            if wait_after_takeover:
                await wait_driver()
            recipient=bytes(SigningKey.generate().verify_key)
            signatures=set()
            successors = []
            # Submit through one standard RPC endpoint, including in the offline-voter check.
            recovery_peer = roster["wan"][min(2, len(roster["wan"]) - 1)]
            recovery_url = "http://" + address(recovery_peer, 4)

            def submit_recovery(sig, raw, expected_hash):
                commitment = {"commitment": "finalized"}
                slot = standalone.rpc(recovery_url, "getSlot", [commitment])
                context = {**commitment, "minContextSlot": slot}
                try:
                    latest = standalone.rpc(recovery_url, "getLatestBlockhash", [context])
                except ValueError as error:
                    details = error.args[0]
                    if isinstance(details, dict) and details.get("message") == "WAN recovery is inactive":
                        return None
                    raise
                if latest["value"]["blockhash"] != expected_hash:
                    return None
                submitted = standalone.rpc(recovery_url, "sendTransaction", [
                    base64.b64encode(raw).decode(),
                    {"encoding": "base64", "skipPreflight": True, "minContextSlot": slot},
                ])
                if submitted != sig:
                    raise RuntimeError("WAN RPC returned a different transfer signature")
                return slot

            for _ in range(2 if restart else 1):
                slot,block,hash_=row[1:]
                sig,raw=standalone.sign_transfer(recovery_payer,recipient,base58.b58decode(hash_),1_000_000)
                if sig in signatures:
                    raise RuntimeError("recovery reused a previously submitted signature")
                signatures.add(sig)
                client_times.setdefault("first_successor_submit_started", time.monotonic_ns())
                while (rpc_slot := await asyncio.to_thread(submit_recovery, sig, raw, hash_)) is None:
                    await asyncio.sleep(.1)
                execution = agreed(await asyncio.gather(*(receipt(p,sig) for p in observers)))
                print(*execution[1], flush=True)
                await check_finality(sig, execution[1][2])
                row = agreed(await asyncio.gather(*(wait(p,"RECOVERED") for p in observers)))
                child = head(row)
                if child["slot"] != int(slot)+1 or child["recent_blockhash"] == hash_ or int(execution[1][2]) != child["slot"]:
                    raise RuntimeError("recovery transfer did not execute in a fresh direct successor")
                client_times.setdefault("first_successor_verified", time.monotonic_ns())
                while True:
                    response = await asyncio.to_thread(
                        standalone.rpc, recovery_url, "getSignatureStatuses",
                        [[sig], {"commitment": "finalized", "minContextSlot": rpc_slot}],
                    )
                    status = response["value"][0]
                    if status is not None:
                        if (status["err"] is not None or status["confirmationStatus"] != "finalized"
                                or status["slot"] != child["slot"]):
                            raise RuntimeError(f"WAN RPC disagrees with the verified recovery receipt: {status}")
                        break
                    await asyncio.sleep(.1)
                await asyncio.gather(*(wait(p,"HEAD") for p in observers))
                successors.append(dict(**child, parent_block_id=block, signature=sig))
                if restart:
                    await asyncio.gather(*(stop(p) for p in observers))
                    observers = [await watch("hard", i) for i in indices]
                    if agreed(await asyncio.gather(*(wait(p,"RECOVERED") for p in observers))) != row:
                        raise RuntimeError("restored hard observers disagree with the final execution head")
                    print("RESTORED CLIENT",*row[1:],flush=True)
            evidence = dict(
                proof_publishers=[roster["wan"][i] for i in indices],
                funding=dict(slot=funded_slot, block_id=funded_id, signature=primary_receipt[1][3],
                             recipient=base58.b58encode(bytes(funded.verify_key)).decode(), lamports=funding),
                pending=dict(slot=int(provisional[2]), signature=pending, hard_before_takeover=pending_observed),
                takeover=takeover, successors=successors, clients_reopened=restart,
                client_monotonic_ns=client_times,
            )
            if private:
                evidence["private_proof"] = private
            (path/"handover.json").write_text(json.dumps(evidence,indent=2)+"\n")
    finally:
        if finality_task:
            finality_task.cancel()
            await asyncio.gather(finality_task, return_exceptions=True)
        if finality_reader:
            await stop(finality_reader)
        await asyncio.gather(*(stop(p) for p in watchers))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="action",required=True)
    init=sub.add_parser("setup");init.add_argument("inventory",type=Path);init.add_argument("directory",type=Path)
    add_profile_options(init, demos=("automatic",))
    init.add_argument("--check-stream", action="store_true")
    init.add_argument("--slot-ms", type=int, choices=(20,300), default=300)
    init.add_argument("--native-wan",action="store_true",help="run stock Agave on the WAN validators in this inventory")
    init.add_argument("--load-accounts",type=int,default=0,help="fund this many independent transfer pairs at genesis")
    probe=sub.add_parser("probe-slots")
    probe.add_argument("directory", type=Path)
    probe.add_argument("--seconds", type=int, default=20)
    run=sub.add_parser("node");run.add_argument("directory",type=Path)
    verify=sub.add_parser("client");verify.add_argument("directory",type=Path);verify.add_argument("--recover",action="store_true")
    verify.add_argument("--show-blocks",action="store_true")
    verify.add_argument("--restart",action="store_true")
    verify.add_argument("--wait-after-takeover",action="store_true")
    verify.add_argument("--private-votes",type=Path)
    args=parser.parse_args()
    if args.action=="setup":
        resolve_profile(args)
        setup(args)
    elif args.action=="node":node(args.directory)
    elif args.action=="probe-slots":asyncio.run(probe_slots(args.directory,args.seconds))
    else:
        if args.private_votes and not args.recover:
            parser.error("--private-votes requires --recover")
        asyncio.run(asyncio.wait_for(client(args.directory,args.recover,args.restart,
                                           args.wait_after_takeover,args.show_blocks,args.private_votes),240))
