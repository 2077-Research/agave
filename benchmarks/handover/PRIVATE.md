# Agave failover with a client-only hard proof

This loopback fixture tests one delayed-message schedule. A client independently verifies a native Votor slow-finality certificate and executes a funding transfer while the five WAN validators still report older finalized heads. The driver then kills the four primary validators and their proof publishers. The private collector and its verifier are closed before the cut. The WAN resumes normal vote delivery after the cut and obtains its own certified continuation.

The driver requires every WAN validator's finalized RPC slot and durable application cursor to remain behind the private checkpoint both just before the cut and just before vote delivery resumes. Two fresh proof streams must then authenticate the original native block ID and application block ID in the takeover ancestry. Both clients must verify successful execution of a fresh WAN transfer from the account funded by the private checkpoint. That transfer must appear in the direct application successor to the verified takeover head.

The fixture uses four equal-weight primary validators and five WAN validators with weights 3, 2, 1, 1, 1. The schedule permits ordinary notarization while withholding finality from the WAN. The collector assembles and verifies the proof using the real native signatures and registered stake. The development bundle explicitly enables the `handover-test` Cargo feature for the delay hook, collector, and diagnostics.

This tests live recovery after delayed vote delivery resumes. Recovery with permanently unavailable signers, reconstruction solely from disk journals, and general mixed-fault conformance remain open.

The later timing sweep coordinates checkpoint readiness before the cut and measures both takeover and verified execution at five stall windows. The uncoordinated fixture preserves the original cutoff schedule for diagnosis. [Timing sweep](README.md)

## Observed runs

| Trial | WAN finalized native slot at the cut | Client-only native slot | Client-only application slot | Takeover application slot | First recovery application slot |
| --- | ---: | ---: | ---: | ---: | ---: |
| First | 11 | 14 | 23 | 27 | 28 |
| Repeat | 9 | 12 | 19 | 23 | 24 |

Both runs passed the native and application ancestry checks and post-cut execution check. All five validators recorded the verified recovery application block in each run. The standard Agave cutoff also passed as a control. [Run evidence](results/private-evidence.json)

## Run

Use a Linux workstation with the Agave build dependencies, the Rust toolchain pinned by the Agave checkout, and Python 3.11 or later with `base58` and `PyNaCl`. From the root of this Agave checkout, build a development bundle. Use a fresh output directory. The fixture binds to loopback ports 31000–31908.

```sh
work=$(mktemp -d)
python3 benchmarks/handover/bundle.py "$work/package" --dev
python3 "$work/package/smoke.py" "$work/run" --private-proof --uncoordinated --batch 4 --stall-ms 12000
```

- `private-proof.bin` contains the client-only native certificate and its WAN ancestry from genesis.
- `private.json` records the independently verified block identities and every WAN validator's observations before the cut and before vote delivery resumes.
- `handover.json` records the verified takeover and recovery successor. It is written after both public proof streams verify the recovery execution.
- `client.log` and `wan-heads.json` retain the receipt transcript and the validators' final observed application cursors.
