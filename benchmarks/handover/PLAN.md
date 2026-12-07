# Agave paired delivery and handover plan

Port the Alpenglow model’s paired LAN-to-WAN delivery to Agave and make a certified checkpoint available to the next eligible WAN leader after a LAN cut. Preserve native LAN Turbine, early WAN replay, Votor’s voting rules, and exact-head takeover authorization. Start from Agave `collision-handover` at `b4f6fb0e1c` and the paired model at `4f54269`. [Handover results](README.md)

The implementation and loopback verification are described in the paired delivery notes. [Paired delivery and checkpoint repair](PORT.md)

The voter-4 trial is the first regression. All WAN replicas can have the source block while a single voter holds the compact offer. The new path must let a different eligible leader obtain that offer after the cut and finalize the checkpoint. Paired block delivery and WAN offer repair have independent switches so their effects can be measured separately.

## 1. Establish a reproducible baseline

- Pin the validator weights, leader schedule, workload, checkpoint cadence, stall window, and egress budget. Reproduce the case in which the LAN delivers the trailing offer only to voter 4 and another eligible WAN leader has a window before voter 4 leads again.
- Trace the same exact block IDs through source receipt and replay, certificate availability, offer publication, direct or repaired receipt, proposal, and hard application. Record authority-proof verification, recovery-bank readiness, and the first verified recovery execution as separate timestamps. Keep the existing client receipt definitions and published timing endpoints.
- Keep the coordinated private-proof run as a safety regression. Use a separate run with the ordinary stall timer active from startup for healthy-path and operational cutoff measurements. [Fixture and controls](PRIVATE.md)

## 2. Relay and repair certified offers

- Reuse the compact `Seal`. Index offers by their exact application parent and certified range. Check the LAN certificate at receipt and verify the complete range and its ancestry before proposal admission. Deduplicate repeated offers and retain the evidence required by protected native candidates.
- Let a WAN replica serve verified offers after the LAN disappears. Notify upcoming WAN leaders when offers arrive and let them request the offer for their projected parent. Keep lookup and repair off the native leader’s blocking path. The leader includes a ready offer at its first eligible proposal opportunity for that parent.
- Publish from validated LAN finality when the required block data and ancestry are available. Use the rooted-footer scan to catch up after startup or missed notifications. Bound retries and prioritize compact offers and missing-parent repair over bulk uploads.

**Pass when** voter 4 is the only direct LAN recipient, a different WAN leader retrieves the exact offer from a WAN peer after the cut, and its native block carries the checkpoint before voter 4’s next window. Both proof clients must verify the preserved hard prefix and successful execution in a newly produced recovery successor. [Offer transport](../../core/src/checkpoint/network.rs) · [Proposal selection](../../core/src/checkpoint.rs)

## 3. Add paired data delivery

- Configure one primary LAN sender per WAN receiver, including explicit assignments for unequal committee sizes. Send the original leader-signed data as soon as the sender can serve it. Deliver the compact offer as certification becomes available. Let the two paths arrive independently and use Agave’s existing checks to bind both to the same block IDs.
- Use the current WAN custody and replay path. Replay in application-parent order and keep durable data and applicable proof requirements on every protective vote path. Use a bounded asynchronous send queue so WAN congestion leaves LAN production independent. Allow WAN peers to supply missing originals after a pair fails.
- Keep cross-tier Turbine as the comparison mode. Compare the modes with identical workload and aggregate LAN-site egress limits. Measure LAN and WAN bytes, retransmissions, queue depth, and time until the next eligible WAN leader can propose the checkpoint.

**Pass when** the paired path verifies the same checkpoint and recovery execution as the existing path, including with out-of-order delivery and one slow or unavailable pair. Confirm that a voter with a missing prerequisite repairs it before emitting a protective vote. [Current cross-tier Turbine](../../turbine/src/block_stream.rs) · [Custody and repair](../../core/src/checkpoint/stream.rs) · [Source replay](../../core/src/checkpoint/replay.rs)

## 4. Tune checkpoint cadence and validate takeover

- Compare fixed cadences of one, four, and eight blocks. Then test a bounded policy that releases a short certified suffix at an age limit and can use larger contiguous batches when the WAN falls behind. Bound each proposal’s work by blocks and bytes. Include idle and low-load runs so the stall timer sees the actual cadence of hard advances.
- Hold the stall window fixed while comparing transport and cadence. A hard application advance starts a fresh stall interval for its exact head. Neutral WAN blocks and provisional work leave that timer running. Preserve native selection and required carry work, and give an eligible certified takeover priority at the matching parent.
- After selecting a transport and cadence, measure the gap between hard application advances with ordinary detection active during startup, healthy load, and WAN delay. Repeat the cut with a checkpoint in flight and with a client-held hard proof. Keep the one-second warmup case as a negative control for the 300 ms, four-block configuration.

**Pass when** the candidate preserves every client-verified hard prefix in the fault runs, produces a verified recovery successor, and keeps the checkpoint backlog bounded at the reported steady load. Report repeated latency distributions and sample counts at a common offered load. Use the loopback cases for correctness and multi-host runs under matched egress limits for transport and timeout conclusions. [Stall timer](../../core/src/checkpoint/control.rs) · [Timing evidence](README.md)

## 5. Profile carrier and recovery state costs

Measure checkpoint readiness to native proposal and native decision before changing the WAN carrier. Profile recovery-bank construction independently of authority-proof verification. If either cost dominates, prototype a lighter native carrier or an isolated warm recovery bank keyed to the exact hard head. Keep persisted-vote-only recovery as a separate milestone with a fixture that can resume without the client aggregate or the original undelivered votes. [Native carrier](../../poh/src/poh_recorder.rs) · [Recovery bank](../../core/src/checkpoint/proof.rs)

## Agave fixes and demo defaults

- [x] Bound the saved recovery block reader to the largest supported payload and keep the existing encoding. Verified a saved payload of 4 MiB plus one byte and a 20 MiB payload through the shared reader.
  - [ ] Finalize a recovery block above 4 MiB on a live cluster and reopen both the WAN validator and the proof client.
- [x] Return recovery application balances, account data, and recent signature status through RPC after takeover. A loopback client submitted a transfer through JSON-RPC, confirmed it as finalized, and read the updated recipient account.
- [x] Give startup a bounded wait for peer repair when a saved source block is missing. A restarted WAN voter repaired the exact saved original before its RPC came back up, and the loopback cluster subsequently verified takeover and recovery execution.
- [x] Accept an empty control peer list for a single WAN voter. Verified startup, takeover, and execution of a new recovery transfer on loopback.
- [x] Close a consecutive WAN slot in the active leader window when its exact parent and selected checkpoint are ready. Preserve native voting, checkpoint admission, cadence, and takeover priority. The early-slot loopback diagnostic matched a proposal before scheduled start to the finalized checkpoint.
- [x] Report `SOFT_FINALIZED` for provisional LAN inclusion, `HARD_FINALIZED` for coverage of the exact transaction block by a verified WAN checkpoint, and `LOCALLY_VERIFIED` for independent execution. Reuse authenticated LAN inclusion, keep optional replay off the hard-finality path, and report the two timings separately. The load smoke exercised both readers, and both recovery clients reopened saved state in the automatic cutoff.
- [x] Default the Collision demo to paired QUIC, completed-slot notifications, event-driven checkpoint publication, and offer repair. The automatic demo uses WAN peers and LAN archives, and the coordinated fixture uses WAN peers under its existing cutoff controls. Keep cross-tier Turbine available for comparisons.
- [x] Expose `--lan-propagation-ms`, with 6 ms in the demo in addition to the 6 ms completion reserve. Use the stock 50 ms propagation reserve on WAN.
- [x] Use adaptive checkpoints of up to four blocks with a 450 ms age threshold, adjustable via `--batch` and `--checkpoint-age-ms`.
- [x] Use a 1 s stall timeout in the coordinated demo, armed at the cut, and a 12 s starting timeout in the automatic demo. Expose `--stall-ms` and record the effective settings and timer arming mode at launch.
