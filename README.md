# Collision on Agave

Collision checkpoints the LAN application chain on a WAN validator committee. If the LAN stops, the WAN can take over and continue execution from the verified checkpoint.

## LAN-to-WAN failover results

**25 of 25 coordinated loopback trials preserved the exact client-verified checkpoint and verified a new transfer after takeover.** Both clients verified takeover in a median of **2.03 s** with the one-second stall window armed at the cut. They verified the first recovery transfer in a median of **2.78 s**.

![Two plots show median time and full trial ranges for verified WAN takeover and first verified recovery execution across five stall windows.](handover.png)

| Stall window | Trials passed | Verified takeover, median (range) | First verified recovery execution, median (range) |
| ---: | ---: | ---: | ---: |
| 1 s | 5/5 | 2.03 s (2.01–2.24) | 2.78 s (2.59–2.86) |
| 2 s | 5/5 | 3.04 s (2.99–3.54) | 3.65 s (3.54–4.15) |
| 4 s | 5/5 | 5.12 s (4.99–5.24) | 5.68 s (5.56–5.79) |
| 8 s | 5/5 | 9.26 s (9.08–9.29) | 9.84 s (9.69–9.86) |
| 12 s | 5/5 | 13.27 s (13.06–13.34) | 13.85 s (13.56–13.96) |

Both measurements start at the LAN cutoff. Takeover ends when both clients verify WAN authority. First recovery execution ends when both clients independently verify the recovery block and its transfer.

The sweep used four LAN validators and five WAN validators on one host, with 300 ms target slots and four LAN blocks per checkpoint. In a separate control, running the one-second timer during warmup caused takeover before the cut. An isolated-delivery trial with a 12-second window took 22.48 s to verify takeover. Production failover times and geographic performance require separate measurements. [Measurement conditions](benchmarks/handover/README.md#measurement-conditions) · [Diagnostic trial data](benchmarks/handover/results/diagnosis.json)

## Evidence and reproduction

- [Per-trial timings and voter evidence](benchmarks/handover/results/sweep.json)
- [Reproduction instructions and demo profiles](benchmarks/handover/README.md#reproduce)
- [Paired delivery, checkpoint batching, and repair results](benchmarks/handover/PORT.md#loopback-results)
- [Source and harness revisions for the archived benchmark](benchmarks/handover/README.md#timing-results)
