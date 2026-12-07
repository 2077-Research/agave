# Agave handover under five stall windows

Collision on Agave preserved the client-verified checkpoint and verified recovery execution in all 25 coordinated loopback cutoffs. The development-only fixture also exercises a late checkpoint and a premature takeover during warmup. [Private-proof fixture](PRIVATE.md)

The paired delivery and WAN offer repair changes have their own reproduction instructions and measurements. [Paired delivery and checkpoint repair](PORT.md)

The cutoff driver measures two endpoints on the same workstation clock. **Takeover** ends when both clients verify WAN authority. **First execution** ends when both clients independently verify the exact first recovery block and successful execution of its transfer. Both intervals start when the driver initiates the primary cutoff. The WAN validators separately record when they apply the last LAN checkpoint, sign the corresponding stall observation, and apply takeover.

## Why the original run took 22.54 seconds

The final outstanding LAN checkpoint moved the hard application head from slot 23 to 27 about 9.89 seconds after the cut. Native WAN slot 52 carried that checkpoint. The LAN had already finalized slot 27 and all five WAN voters had replayed its block before the cut. This separates the late checkpoint inclusion from execution of the LAN block. The repeat applied its last LAN checkpoint about 0.46 seconds after the cut. The two runs took about 12.65 and 12.72 seconds from their final checkpoints to client-verified takeover. The stall timer returned to a full 12 seconds each time the hard application head advanced. [Original run evidence](results/private-evidence.json)

Two uncoordinated reruns in which all five WAN voters received the trailing checkpoint offer before cutoff took 13.45 and 13.22 seconds to verified takeover. Three runs triggered during distribution of the trailing offer. They took 13.12, 13.10, and 14.62 seconds. In each, some validators learned the offer through native consensus after the cut even though they already had the streamed blocks.

The isolated-delivery test gave the trailing certified offer only to WAN voter 4. In two trials it included the offer in its leader window at native slots 44 and 52. The first WAN voters applied those checkpoints about 7.01 and 9.83 seconds after the cut, and both clients verified takeover after 19.68 and 22.48 seconds. In the slot-52 trial, voter 4 had the offer ready 0.19 seconds before the cut. The third trial took over at the earlier hard checkpoint before voter 4 had a leader window. The isolation test reproduces the delay and timer reset. Selective offer delivery is a hypothesis for the original run. The original logs identify voter 4 as the slot-52 proposer and leave the cutoff delivery pattern unknown. [Diagnostic trials](results/diagnosis.json)

## Measurement conditions

The sweep ran serially on loopback with four equal-weight LAN validators, five WAN validators with weights 3, 2, 1, 1, 1, 300 ms target slots, and four LAN blocks per checkpoint. Each trial uses fresh validators, genesis and custody directories. The driver waits until every WAN voter can propose the same client-verified checkpoint, and limits pending LAN offers to its source boundary. The client verifies a native hard proof while the WAN's independently observable heads remain older. The driver cuts the primary, arms stall detection, and resumes delayed vote delivery. From that point, each voter uses the ordinary stall logic, including re-arming when the checkpoint becomes hard. The clients verify the exact checkpoint ancestry and a fresh transfer from the account funded by that checkpoint.

The coordinated results measure a warm cutoff with one known checkpoint boundary. The one-second timer was armed at the cut for these measurements. Its behavior during healthy production is a separate question. Four 300 ms slots put the nominal checkpoint cadence at about 1.2 seconds even with continuous production.

With a one-second timer active during initialization and ordinary checkpointing, the uncoordinated control verified WAN takeover before the driver attempted the primary cut. That run is a premature takeover, so it contributes no cut-to-failover timing. [One-second control](results/diagnosis.json)

## Timing results

All 25 trials preserved the exact client-held checkpoint, verified the recovery transfer, and converged to the same application block on all five WAN voters. The last checkpoint applied on every WAN voter within 0.77 seconds of the cut in every coordinated trial.

| Configured stall window | Passed | Takeover median (range) | First execution median (range) |
| ---: | ---: | ---: | ---: |
| 12 s | 5/5 | 13.27 s (13.06–13.34) | 13.85 s (13.56–13.96) |
| 8 s | 5/5 | 9.26 s (9.08–9.29) | 9.84 s (9.69–9.86) |
| 4 s | 5/5 | 5.12 s (4.99–5.24) | 5.68 s (5.56–5.79) |
| 2 s | 5/5 | 3.04 s (2.99–3.54) | 3.65 s (3.54–4.15) |
| 1 s | 5/5 | 2.03 s (2.01–2.24) | 2.78 s (2.59–2.86) |

[Per-run timing and voter evidence](results/sweep.json)

These observations cover the warm loopback schedules above. Production timeout sizing, geographic latency, long-tail takeover behavior, and recovery from persisted votes alone require separate evidence.

The publication check ran the cleaned fixture once at each stall window and once with the trailing offer isolated to voter 4. All six checks passed. The one-recipient check verified the delivery restriction and recovery, while its leader schedule produced a shorter takeover. These checks are separate from the 25-trial timing result. [Publication check](results/review.json) · [Source release verification](results/verification.json)

The source release record preserves the original build revisions and binary hashes. The published commit `28e17b866d` has the recorded Agave source tree, and the packaged harness files at `b4f6fb0e1c` match the recorded checksums. To rebuild that source and harness, check out `b4f6fb0e1c` and pass `--engine-rev 28e17b866d` to the bundle command below. The rebuilt binaries embed the published revision and therefore have different checksums. [Agave source commit](https://github.com/2077-Research/agave/commit/28e17b866d5e31fd8b91ad1b837fcc756110e243) · [Harness commit](https://github.com/2077-Research/agave/commit/b4f6fb0e1cf4fa6d974915170283255ead7c7ef5)

## Reproduce

From the root of this Agave checkout, build a development bundle. Use a Linux workstation with Agave’s build dependencies, its pinned Rust toolchain, and Python 3.11 or later with `base58` and `PyNaCl`. The normal bundle leaves the development hooks disabled. The driver runs serially because the fixtures use fixed loopback ports.

```sh
work=$(mktemp -d)
python3 benchmarks/handover/bundle.py "$work/package" --dev
python3 "$work/package/handover.py" "$work/sweep"
python3 "$work/package/handover.py" "$work/race" --uncoordinated --race-seal --stall-ms 12000 --trials 3
python3 "$work/package/handover.py" "$work/one-recipient" --uncoordinated --race-seal --offer-voter 4 --stall-ms 12000 --trials 3
python3 "$work/package/handover.py" "$work/short-ungated" --uncoordinated --stall-ms 1000 --trials 1
```

The default sweep runs five trials at each configured window. Each trial retains the raw private proof, the two clients' verified result, the five voters' clocks and the per-process logs. The sweep writes a summary with binary SHA-256 digests and an entry for every attempt. A premature takeover in the ungated control appears as a failed cutoff trial with its diagnostic log. The driver excludes it from cut-to-takeover measurements.

## Demo profiles and client receipts

Run the coordinated demo from a development bundle and the automatic demo from either bundle.

```sh
python3 "$work/package/handover.py" "$work/demo" --demo coordinated --trials 1 --seed 2077
python3 "$work/package/smoke.py" "$work/automatic" --demo automatic --restart --seed 2077
```

Both profiles enable paired QUIC with completed-slot notifications, finality-driven checkpoint publication, and offer repair. They use `--batch 4`, `--checkpoint-age-ms 450`, and `--lan-propagation-ms 6`. The 450 ms age makes a short batch eligible for selection. LAN keeps the additional 6 ms completion reserve and WAN uses the stock reserves. The coordinated profile arms its 1 s timer at the cut. The automatic profile uses a 12 s timer throughout startup and operation. Override either timeout with `--stall-ms`, and use `--transport turbine` to compare cross-tier delivery. The run prints the effective profile and saves it in `demo.json`. The coordinated fixture limits offers to its selected proof boundary and uses WAN peer repair during the cut. LAN archive repair is available in the automatic profile.

Add `--require-before-slot` to a diagnostic run that queues successive checkpoints for the same WAN leader. The check matches the early proposal to the checkpoint that finalized in that native slot.

`checkpoint-host watch` reports `SOFT_FINALIZED` for provisional LAN inclusion and `HARD_FINALIZED` for verified application inclusion in the WAN hard history. `checkpoint-host watch-replay` runs independent SVM replay and reports `LOCALLY_VERIFIED` with the result. Run the two readers in separate processes when both receipts are needed. The replay reader keeps its recovery state and can reopen it. The finality reader can reverify from its registered genesis on reconnect. Load reports measure hard finality and local verification separately, and the original execution-based throughput metric continues to count successful transfers.
