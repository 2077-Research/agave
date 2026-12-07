# Agave paired delivery and checkpoint repair

Paired transport gives each WAN validator one configured LAN sender. A sender forwards complete leader-signed originals from its local Agave ledger before it needs a LAN certificate. By default the paired launcher uses Agave's Quinn and TLS stack on a dedicated QUIC endpoint. Each original uses a bidirectional stream on the persistent pair connection. Both peers check the configured validator identity, and the WAN sends its receipt on that stream after authenticating and durably retaining the exact original. The sender retries unacknowledged blocks after reconnecting. Queued and unacknowledged payloads share a per-peer byte limit. An original that misses the direct path can arrive through exact-block repair from another WAN validator. Use `--pair-protocol tcp` for the pipelined TCP comparison.

The paired launcher forwards Agave's completed-slot notifications to the local sidecar. It refreshes the ledger secondary and queues the exact block ID. Startup and one-second recovery scans cover the unrooted window and the 64 slots behind the last root. These scans can retry a notice that was missed or an original that hit a full send queue. For manual launches, set `AGAVE_PAIR_EVENTS` to the same local Unix socket path for the LAN validator and its sidecar.

For a manual QUIC pair, the LAN sidecar uses `AGAVE_PAIR_QUIC_PEERS` with comma-separated `pubkey@address:port` entries. The WAN validator uses `AGAVE_PAIR_LISTEN` as its UDP bind address and `AGAVE_PAIR_QUIC_SOURCE` as the expected LAN identity. Both use `AGAVE_PAIR_QUIC_KEYPAIR` with the path to their own validator identity.

Certified offers travel separately. The LAN source sidecar can publish from a validated native finality event once it has the required block ancestry. It also scans the rooted ledger to catch up after startup or missed events. WAN validators can fetch an offer from their peers by exact application parent. A peer serves an offer after local replay and checks complete. If an offer stays missing, a background worker can request the seal from a LAN publisher's archive even after its push cursor has advanced. The WAN leader can use a ready offer for its current parent, and every protective vote still passes native admission.

Fixed cadence uses the configured number of LAN blocks per checkpoint. In age mode, the LAN sends certified one-block offers. The WAN leader selects a contiguous range once it reaches the configured size or its oldest offer reaches the age limit. That exact range stays selected for its application parent while the combined proof replays. A rejected range can be shortened and rechecked. Takeover still requires the existing stall certificate for the exact hard head.

Checkpoint replay wakes the scheduled WAN leader while its native block is open. Within the active leader window, the leader can close the next slot as soon as its exact parent and selected checkpoint are ready, including before the slot's scheduled start. Native voting and checkpoint admission still apply, including takeover priority for the exact hard head. A sealed block stays immutable, and a later offer can use the next eligible native slot.

The offer receiver returns the offered block ID once it retains the offer or finds an exact duplicate. At capacity it returns a retry response, so the sender keeps its cursor on the same offer. A receiver that has advanced reports its hard source head separately. The sender can resume from that head when it recognizes the exact boundary in its local publication chain.

## Early proposal regression

In three seeded loopback cutoffs with a 12-second stall window, voter 0 repaired the offer after the cut and carried it at native slot 20. Voter 4 was the only direct recipient and its next leader slot was 44. The matching proposal entered block assembly 152, 223, and 116 ms before its ordinary local block timeout. Both clients preserved the hard checkpoint and verified the recovery transfer in all three trials. Verified takeover took 13.16, 13.25, and 13.35 seconds from the cut.

## Adaptive batching regression

A cutoff after the early-proposal change produced 24 single-block checkpoints with the batch limit set to eight and the age limit set to 450 ms. The selector used the first block whenever combined replay was still pending at age expiry. With the selected range held through replay, two reruns at the same settings verified seven two-block checkpoints, two three-block checkpoints, and two eight-block checkpoints in total. Both reruns preserved the clients' hard history and verified execution in a new recovery successor.

## Loopback results

The measurements below are from the original paired delivery evaluation, which used TCP for paired originals.

With seed 2077 and a 12-second stall window, voter 4 was the sole direct recipient of the trailing checkpoint offer in both trials. Voter 1 fetched the offer after the cut and finalized it at native slot 18. Voter 4's next turn was slot 44. Verified takeover took 13.17 and 13.28 seconds from the cut. The two clients verified execution in the first recovery successor at 13.66 and 13.79 seconds. All five WAN voters converged to that successor in each trial. The previous isolated-offer fixture observed a 22.48-second takeover when voter 4 carried the checkpoint in its own slot-52 window. [Prior isolated trial](README.md)

In those seeded trials, voter 1 took 0.12–0.18 seconds from local offer readiness to proposal and another 0.12–0.24 seconds from proposal to hard application. The gap between the later client authority verification and the later recovery-bank readiness was 0.06–0.10 seconds. The configured stall window accounted for most of the observed cut-to-takeover interval.

With paired delivery, publication from native finality, and WAN offer repair enabled together, voter 1 finalized the isolated offer at slot 19. Verified takeover took 13.23 seconds and verified execution in the first recovery successor took 13.74 seconds.

Both transports passed both coordinated trials with the same validator seed, a 100 Mbit/s LAN payload cap, and a two-second stall window. The clients preserved the private hard checkpoint and verified the recovery transfer in all four trials.

| Cross-tier transport | Verified takeover | First verified recovery execution |
| --- | ---: | ---: |
| Paired | 3.10–3.25 s | 3.65–3.85 s |
| Turbine | 2.99–3.08 s | 3.45–3.65 s |

With the pair to voter 0 disabled, both trials recovered originals spanning source slots 7, 6, 5, and 4 in that order. The logs match the repaired checkpoint tip to its native admission and subsequent protective vote. The two observers verified the checkpoint and its recovery transfer.

In the 90-second paired workload, the sender offered 556,972 transfers. Every 10-second measurement window contained transfers with verified hard execution, and the independent certificate and execution readers both advanced. Each of the four WAN voters applied 133 hard checkpoints across startup, load, and drain. The longest observed gap between hard checkpoints was 4.15 seconds, and no voter applied takeover with the LAN active. At each recorded WAN checkpoint application there were at most four newer published checkpoints waiting. Every WAN voter replayed at least one exact LAN block before its first compact offer was published.

The 15-second idle probe also passed with the ordinary stall timer active. Each WAN voter applied six hard checkpoints. The longest observed gap between those checkpoints was 1.22 seconds.

The fixed one-, four-, and eight-block configurations verified recovery. The adaptive configuration with an eight-block maximum and a 450 ms age limit carried batches of two, five, and eight blocks in the recorded run. The two-block maximum with a four-second age limit carried one- and two-block batches. Each cutoff preserved the clients' hard history and verified a new recovery transfer.

These are single-host loopback observations. Geographic performance, production timeout sizing, and recovery using persisted votes alone remain outside the measurements. [Per-run evidence](results/port.json)

## Run the checks

Build the development fixture as described in the handover README. The runs below use fixed local ports and need to run serially. The development fixture delays delivery of native votes to construct the client-held checkpoint test. [Bundle instructions](README.md)

```sh
package="$work/package"
python3 "$package/handover.py" "$work/offer-repair" \
    --uncoordinated --race-seal --offer-voter 4 --repair-offers --stall-ms 12000 --trials 3
python3 "$package/handover.py" "$work/offer-repair-seeded" \
    --uncoordinated --race-seal --offer-voter 4 --repair-offers --stall-ms 12000 --seed 2077 --trials 2
python3 "$package/handover.py" "$work/combined" \
    --uncoordinated --race-seal --offer-voter 4 --repair-offers --transport paired --publish-events \
    --require-early-proposal --stall-ms 12000 --seed 2077 --trials 1
python3 "$package/handover.py" "$work/paired" \
    --transport paired --pair-protocol tcp --repair-offers --site-bps 100000000 --seed 2077 --stall-ms 2000 --trials 2
python3 "$package/handover.py" "$work/turbine" \
    --transport turbine --repair-offers --site-bps 100000000 --seed 2077 --stall-ms 2000 --trials 2
python3 "$package/handover.py" "$work/pair-out" \
    --transport paired --drop-pair 0 --repair-offers --site-bps 100000000 --seed 2077 --stall-ms 2000 --trials 2
python3 "$package/smoke.py" "$work/age" \
    --transport paired --repair-offers --publish-events --batch 8 --checkpoint-age-ms 450 \
    --require-adaptive-batch --stall-ms 12000 --seed 2077
python3 "$package/smoke.py" "$work/age-full" \
    --transport paired --repair-offers --publish-events --batch 2 --checkpoint-age-ms 4000 --stall-ms 12000
for batch in 1 8; do
    python3 "$package/smoke.py" "$work/fixed-$batch" \
        --transport paired --repair-offers --publish-events --batch "$batch" --stall-ms 12000 --site-bps 100000000
done
python3 "$package/smoke.py" "$work/idle" \
    --transport paired --repair-offers --publish-events --batch 4 --probe-seconds 15 --stall-ms 12000
python3 "$package/smoke.py" "$work/load" \
    --transport paired --repair-offers --publish-events --batch 4 --sustain --stall-ms 12000 --site-bps 100000000
```

`--stall-ms` with `--load`, `--sustain`, or `--probe-seconds` keeps the LAN active and checks that WAN hard checkpoints advance without applying takeover. `--site-bps` uses one shared payload pacing budget across the LAN senders on a single host. The output `egress.json` gives successful original payload transfers, sampled sender depth including the in-flight item, and paired sends dropped or failed at the application layer. Paired payloads are counted after the receiver confirms durable custody. The counts exclude transport headers, kernel retransmission, and traffic from native consensus and the offer repair service. LAN original responses can include client reads as well as validator repair.

The handover runner samples the native leader schedule at each isolation cutoff and checks the actual subsequent carrier. The optional seed pins the test validator identities and native leader schedule, while the driver observes the cutoff slot in each run. It retains both clients’ proof observations and each voter’s hard-head and takeover times. The client records verified authority, recovery-bank readiness, and verified execution separately. The existing takeover endpoint is retained for comparison with the previous sweep. [Original sweep](README.md)
