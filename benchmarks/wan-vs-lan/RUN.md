# Run the WAN vs. LAN benchmark

Run these commands from the Agave repository root on Linux. The recorded table is available with `python3 benchmarks/wan-vs-lan/throughput.py`. A fresh run uses Python 3.11+, the Agave build dependencies, Python packages `base58` and `PyNaCl`, SSH, rsync, and eight machines. The two topologies reuse the dedicated client and its ingress validator.

## Prepare the binaries and genesis

```sh
bench=$PWD/benchmarks/wan-vs-lan
work=$PWD/target/wan-vs-lan
rev=1e809a7adad6b413f70c3e2171ab7a89b4fa9e87
mkdir -p "$work"
export CI_COMMIT="$rev" CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
git worktree add --detach "$work/stock-source" "$rev"
cp "$bench/block-count.rs" "$work/stock-source/validator/src/bin/block-count.rs"
(cd "$work/stock-source" && cargo build --release --locked --target-dir "$work/stock-build" -p agave-validator -p solana-genesis -p solana-keygen --bin agave-validator --bin solana-genesis --bin solana-keygen --bin block-count)
native=$work/stock-build/release

git clone https://github.com/anza-xyz/tpu-tools.git "$work/tpu-tools"
git -C "$work/tpu-tools" checkout 517f005b558b272424c54e5b28cefa1601fb7990
git -C "$work/tpu-tools" apply "$bench/send-time.patch"
(cd "$work/tpu-tools" && env -u CI_COMMIT -u CARGO_PROFILE_RELEASE_LTO -u CARGO_PROFILE_RELEASE_DEBUG -u CARGO_PROFILE_RELEASE_CODEGEN_UNITS cargo build --release --locked -p solana-transaction-bench)
client=$work/tpu-tools/target/release/solana-transaction-bench

python3 "$bench/genesis.py" "$native" "$work/genesis"
python3 "$bench/package.py" "$native/agave-validator" "$client" "$work/genesis" "$work/deploy.tar.gz" --block-count "$native/block-count"
```

For 50, 20 and 10 ms, build the timing-adjusted validator in a separate checkout. A stock run uses the first build at 200 and 100 ms.

```sh
git worktree add --detach "$work/short-source" "$rev"
git -C "$work/short-source" apply "$bench/short-slots.patch"
(cd "$work/short-source" && cargo build --release --locked --target-dir "$work/short-build" -p agave-validator --bin agave-validator)
```

For a local smoke check, run `python3 "$bench/loopback.py" "$native/agave-validator" "$client" "$work/genesis" "$work/smoke" 200`.

## Run on prepared hosts

Use four equal-spec machines in one data center, three matching remote machines, and a dedicated client in the first data center. Each host needs Python 3, rsync, and a benchmark account. The runner starts validators as systemd user services under the non-root SSH account. Permit benchmark traffic among those hosts on TCP/UDP 31000–31065.

During validator host setup, enable lingering for the benchmark account with `loginctl enable-linger <account>` so its user manager stays up between SSH sessions. Agave requires a file descriptor limit of 1,000,000. If the user manager's hard limit is lower, use `systemctl edit user@<UID>.service` to add the following drop-in for that account and restart that manager before running the benchmark.

```ini
[Service]
LimitNOFILE=1000000
```

The runner checks the user service and file descriptor limit on each validator host before staging keys. The benchmark account owns the ledgers and validator logs, and the runner collects the log excerpts over SSH. If you used the previous setup, remove any passwordless sudo rules added specifically for this benchmark.

Create `$work/inventory/hosts.toml`. Replace these example addresses with the IPs assigned to your hosts. An optional `stop_before_unix` field sets a deadline for starting a new measurement.

```toml
client = "192.0.2.10"
primary = ["192.0.2.11:31000", "192.0.2.12:31000", "192.0.2.13:31000", "192.0.2.14:31000"]
wan = ["192.0.2.11:31000", "198.51.100.21:31000", "198.51.100.22:31000", "203.0.113.23:31000"]
```

Put the host logins in `$work/inventory/ssh-config` and their verified SSH host keys in `$work/inventory/known_hosts`. Set `SSH_KEY` to the path of your benchmark SSH identity. Stage the bundle in the benchmark account's home directory on each host.

```bash
inventory=$work/inventory
ssh_opts=(-F "$inventory/ssh-config" -i "$SSH_KEY" -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile="$inventory/known_hosts")
hosts=$(python3 -c 'import sys,tomllib; h=tomllib.load(open(sys.argv[1],"rb")); print(*dict.fromkeys([h["client"]]+[p.split(":")[0] for p in h["primary"]+h["wan"]]))' "$inventory/hosts.toml")
for host in $hosts; do
  ssh "${ssh_opts[@]}" "$host" 'mkdir -p ~/stock-agave && tar -xzf - -C ~/stock-agave && cd ~/stock-agave && sha256sum --quiet -c sha256.txt' < "$work/deploy.tar.gz" || exit 1
done
python3 "$bench/throughput.py" --run "$inventory" "$SSH_KEY" "$work/genesis" "$work/results" --short-binary "$work/short-build/release/agave-validator"
```

Omit `--short-binary` for the two stock targets alone. Each run takes a new output directory. The runner starts each topology from genesis, funds 1,024 payers, uses the unpaced Anza QUIC client, counts successful workload transfers in finalized blocks at the ingress, and saves the client observations alongside the per-block counts. Genesis creates fresh private test keys locally. The runner delivers each host's required keys separately over SSH.

## Recover a count from the stopped ledger

The observer saves `window.json` before requesting block history. If RPC counting fails after that point, the runner stops the ingress validator and invokes the bundled `block-count` reader under the same account. It sends one `publicKey` per line from the genesis payer file. The reader uses the slots from `start[1]` and `end[1]` in `window.json` and follows the rooted parent chain backwards from the end to the start. It opens the ledger read-only.

The runner writes `blocks.json` and `summary.json` using the original client timestamps and observations. `summary.json` records `count_source` as `ledger` for a recovered run. The original RPC failure remains in `observer.log`. If the ingress could not be stopped or its ledger lacks the required transaction statuses, check `recount-error.txt` in the trial directory.

The published 200 ms LAN trial predates `window.json`. Its bounds were reconstructed from the generator log and root polls. Fresh runs save the window bounds directly.
