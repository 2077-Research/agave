"""Build Agave private-devnet binaries and record the source and optional slot timing profile."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

here=Path(__file__).resolve().parent
repo=here.parents[1]
build=here.parent/"build"
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("output", type=Path)
parser.add_argument("--engine-rev", default="HEAD", help="Agave Collision commit to package")
parser.add_argument("--dev", action="store_true", help="enable the loopback private-proof test hooks")
parser.add_argument("--tune-20ms", action="store_true",
                    help="scale the 20 ms leader production reserve equally in both validators")
args = parser.parse_args()
out=args.output.resolve()
out.mkdir()
build.mkdir(exist_ok=True)
env=os.environ|{"CARGO_PROFILE_RELEASE_LTO":"off","CARGO_PROFILE_RELEASE_DEBUG":"0","CARGO_PROFILE_RELEASE_CODEGEN_UNITS":"16"}
revisions={"native":"1e809a7adad6b413f70c3e2171ab7a89b4fa9e87",
           "collision":subprocess.check_output(["git","rev-parse","--verify","--end-of-options",
                args.engine_rev+"^{commit}"],cwd=repo,text=True).strip()}
benchmark_rev = subprocess.check_output(["git","rev-parse","HEAD"],cwd=repo,text=True).strip()
def harness_file(name):
    path = (here / name).relative_to(repo).as_posix()
    return subprocess.check_output(["git","show",f"{benchmark_rev}:{path}"],cwd=repo)
patch = harness_file("20ms-slots.patch") if args.tune_20ms else None
for mode,rev in revisions.items():
    source=build/(f"agave-validator-{rev}" + ("-20ms" if patch else ""))
    source.mkdir(exist_ok=True)
    with subprocess.Popen(["git","archive",rev],cwd=repo,stdout=subprocess.PIPE) as archive:
        subprocess.run(["tar","-x","-C",source],stdin=archive.stdout,check=True)
        if archive.wait():raise RuntimeError("archive failed")
    if patch:
        subprocess.run(["patch","--batch","--fuzz=0","-p1"],input=patch,cwd=source,check=True)
    dest=out/mode;dest.mkdir()
    packages=["agave-validator","solana-genesis","solana-keygen"] if mode=="native" else ["agave-validator","solana-core"]
    binaries=packages if mode=="native" else ["agave-validator","checkpoint-host"]
    cmd=["cargo","build","--release","--locked","-j6","--target-dir",build/"agave-target"]
    if mode=="collision":
        features = "agave-unstable-api"
        if args.dev:
            features += ",solana-core/handover-test"
        cmd += ["--features",features]
    for pkg in packages:cmd+=["-p",pkg]
    for binary in binaries:cmd+=["--bin",binary]
    # The exported source lives inside the benchmarks repository. Agave's CI
    # version override identifies the engine commit in its public version string.
    subprocess.run(cmd,cwd=source,env=env | {"CI_COMMIT":rev},check=True)
    for binary in binaries:shutil.copy2(build/"agave-target/release"/binary,dest/binary)
    version = subprocess.check_output([dest/"agave-validator","--version"],text=True)
    if f"src:{rev[:8]}" not in version:
        raise ValueError(f"{mode} validator reports an unexpected revision: {version.strip()}")
for name in ("standalone.py","cluster.py","smoke.py","handover.py","turbine_smoke.py","load.py","load_report.py","receipt_progress.py","loopback.toml","private.toml"):
    (out/name).write_bytes(harness_file(name))
files={}
for path in sorted(out.rglob("*")):
    if path.is_file():
        with path.open("rb") as f:files[str(path.relative_to(out))]=hashlib.file_digest(f,"sha256").hexdigest()
manifest = {"revisions":revisions,"sha256":files}
manifest["revisions"]["benchmarks"] = benchmark_rev
if args.dev:
    manifest["handover_test"] = True
if patch:
    manifest["slot_profile"] = {"patch":"20ms-slots.patch","sha256":hashlib.sha256(patch).hexdigest()}
(out/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n")
