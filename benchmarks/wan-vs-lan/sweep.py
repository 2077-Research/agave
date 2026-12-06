"""Measure transfer throughput on LAN and WAN while keeping the client fixed."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import tempfile
import time
import tomllib
import uuid

SLOTS = (200, 100, 50, 20, 10)


def sweep(args):
    run = args.lease
    inventory = tomllib.loads((run/"hosts.toml").read_text())
    deadline = inventory.get("stop_before_unix")
    run_id = "agave-net-" + uuid.uuid4().hex
    client = inventory["client"]
    topologies = dict(lan=inventory["primary"],wan=inventory["wan"])
    if topologies["lan"][0] != topologies["wan"][0]:
        raise ValueError("the LAN and WAN must share their client ingress")
    roles = {p.split(":")[0]:i for peers in topologies.values() for i,p in enumerate(peers)}
    if len(roles)!=7 or client in roles:
        raise ValueError("expected seven validator hosts and a dedicated client")
    topologies = {k:topologies[k] for k in args.topologies}
    roles = {p.split(":")[0]:i for peers in topologies.values() for i,p in enumerate(peers)}
    ssh = ["ssh","-F",str(run/"ssh-config"),"-o","BatchMode=yes","-o","ConnectTimeout=6",
           "-o","StrictHostKeyChecking=yes","-o","UserKnownHostsFile="+str(run/"known_hosts"),
           "-o","IdentitiesOnly=yes","-i",str(args.identity)]
    control = Path(tempfile.gettempdir())/run_id
    control.mkdir(mode=0o700,exist_ok=True)
    ssh.extend(["-o","ControlMaster=auto","-o","ControlPersist=45","-o","ControlPath="+str(control/"%C")])
    def remote(ip, *cmd, **kw):
        return subprocess.run([*ssh,ip,shlex.join(str(c) for c in cmd)],check=True,**kw)
    def copy(src,dst):
        subprocess.run(["rsync","-aq","-e",shlex.join(ssh),str(src),str(dst)],check=True)
    hosts = [client,*roles]
    def parallel(action, group):
        with ThreadPoolExecutor(max_workers=len(group)) as pool:
            return list(pool.map(action,group))
    homes = dict(zip(hosts,parallel(lambda ip:remote(ip,"pwd",capture_output=True,text=True).stdout.strip(),hosts)))
    args.output.mkdir(exist_ok=True)
    def prepare(ip):
        path = homes[ip]+"/stock-agave/keys/"
        remote(ip,"mkdir","-p","-m","700",path)
        keys = args.genesis/"keys"
        index = roles.get(ip,0)
        for name,src in (("identity.json",keys/str(index)/"identity.json"),
                          (("payers.json",keys/"payers.json") if ip==client else ("vote.json",keys/str(index)/"vote.json"))):
            copy(src,ip+":"+path+name)
        with (args.output/f"host-{ip}.txt").open("w") as f:
            remote(ip,"uname","-a",stdout=f)
            remote(ip,"lscpu",stdout=f)
            remote(ip,"free","-b",stdout=f)
            remote(ip,"lsblk","-o","NAME,MODEL,SIZE",stdout=f)
            for other in hosts:
                if other!=ip:
                    # Geography is part of the result. ICMP may be filtered by the provider.
                    subprocess.run([*ssh,ip,"ping -n -c 2 -w 2 "+other],stdout=f,stderr=f)
    missing = [ip for ip in hosts if not (args.output/f"host-{ip}.ready").exists()]
    if missing:
        parallel(prepare,missing)
        for ip in missing:
            (args.output/f"host-{ip}.ready").touch()
    binary = "agave-validator"
    if args.short_binary:
        if not set(args.slots) <= {50,20,10}:
            raise ValueError("the short-slot profile is only used at 50, 20 and 10 ms")
        binary = "agave-short"
        with args.short_binary.open("rb") as f:
            digest = hashlib.file_digest(f,"sha256").hexdigest()
        def stage(ip):
            root = homes[ip]+"/stock-agave/"
            path = root+binary
            remote(ip,"cp","--reflink=auto","--no-clobber",root+"agave-validator",path)
            subprocess.run(["rsync","-azc","-e",shlex.join(ssh),str(args.short_binary),ip+":"+path],check=True)
            if remote(ip,"sha256sum",path,capture_output=True,text=True).stdout.split()[0]!=digest:
                raise RuntimeError("short-slot executable checksum mismatch")
        parallel(stage,roles)
    else:
        digest = json.loads((args.genesis / "manifest.json").read_text())["stock_binaries"][binary]
        def check_validator(ip):
            path = homes[ip] + "/stock-agave/" + binary
            if remote(ip, "sha256sum", path, capture_output=True, text=True).stdout.split()[0] != digest:
                raise ValueError(f"stock validator checksum mismatch at {ip}")
        parallel(check_validator, roles)
    for slot in args.slots:
        for topology,peers in topologies.items():
            dest = args.output/f"{topology}-{slot}"
            if (dest/"summary.json").exists():
                continue
            if deadline is not None and time.time()+args.seconds+95>=deadline:
                print("Stopping before timed release",flush=True)
                return
            dest.mkdir(exist_ok=True)
            tag = f"{run_id}-{dest.name}"
            (dest/"profile.json").write_text(json.dumps(dict(binary=binary,slot_ms=slot,unit=tag,
                sha256=digest))+"\n")
            ips = [p.split(":")[0] for p in peers]
            print("Starting",dest.name,flush=True)
            def start(i):
                ip=ips[i]
                root=homes[ip]+"/stock-agave/"
                remote(ip,"sudo","systemd-run","--unit",tag,"--property=KillMode=control-group",
                       "--property=LimitNOFILE=1000000","--property=RuntimeMaxSec=270",
                       "python3",root+"node.py",root+binary,root+f"genesis/{slot}",root+"keys",
                       root+tag,peers[i],peers[0],capture_output=True)
            root=homes[client]+"/stock-agave/"
            try:
                start(0)
                host, port = peers[0].split(":")
                remote(client,"python3","-c",
                       "import socket,time,sys\nfor i in range(120):\n try:\n"
                       "  socket.create_connection((sys.argv[1],int(sys.argv[2])),.5).close();break\n"
                       " except OSError:time.sleep(.2)\nelse: raise TimeoutError('entrypoint')",host,port)
                parallel(start,[1,2,3])
                with (dest/"observer.log").open("w") as f:
                    remote(client,"python3",root+"observe.py",root+"solana-transaction-bench",root+"keys/payers.json",
                           root+"keys/identity.json",root+tag,*peers,"--seconds",str(args.seconds),
                           "--genesis",root+f"genesis/{slot}/report.txt",
                           stdout=f,stderr=subprocess.STDOUT,timeout=args.seconds+155)
            except (subprocess.SubprocessError,OSError) as e:
                (dest/"failure.txt").write_text(str(e)+"\n")
            finally:
                # Save all client-side observations even if discovery, load or counting failed.
                try:
                    copy(client+":"+root+tag+"/",str(dest)+"/")
                except subprocess.CalledProcessError as e:
                    (dest/"collection-error.txt").write_text(str(e)+"\n")
                def stop(ip):
                    with (dest/f"{ip}.log").open("w") as f:
                        subprocess.run([*ssh,ip,"sudo systemctl stop "+tag],stdout=f,stderr=f)
                        cmd = ["sudo","journalctl","--no-pager","-u",tag,"--grep",
                               r"Unable to produce window|block_creation_loop.*new fork|new root [0-9]+$|consensus_pool_generated_certs|attempt_start_leader_count"]
                        subprocess.run([*ssh,ip,shlex.join(cmd)],stdout=f,stderr=f)
                        subprocess.run([*ssh,ip,"sudo journalctl --no-pager -u "+tag+" -n 160"],stdout=f,stderr=f)
                parallel(stop,ips)
            if (dest/"summary.json").is_file():
                print(dest.name,(dest/"summary.json").read_text(),flush=True)
            else:
                print("Measurement failed",dest.name,flush=True)


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("lease","identity","genesis","output"):
        p.add_argument(name,type=lambda s:Path(s).expanduser().resolve())
    p.add_argument("--seconds",type=int,default=60)
    p.add_argument("--slots",type=int,choices=SLOTS,nargs="+",default=SLOTS)
    p.add_argument("--short-binary",type=lambda s:Path(s).resolve())
    p.add_argument("--topologies",choices=("lan","wan"),nargs="+",default=("lan","wan"))
    args=p.parse_args()
    with (args.lease/"sweep.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        sweep(args)
