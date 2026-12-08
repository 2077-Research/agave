# WAN vs. LAN performance

## Results

At a 100 ms slot target, stock Agave finalized **48,574 transfers/s on LAN** and **10,148 transfers/s on WAN** in the published pair, a **4.79×** difference.

| Slot target | Agave build | LAN finalized TPS | WAN finalized TPS | LAN / WAN |
| ---: | --- | ---: | ---: | ---: |
| 200 ms | Stock | 26,522 | 11,694 | 2.27× |
| 100 ms | Stock | 48,574 | 10,148 | 4.79× |
| 50 ms | Timing-adjusted | 32,546 | 10,644 | 3.06× |
| 20 ms | Timing-adjusted | 21,773 | 6,367 | 3.42× |
| 10 ms | Timing-adjusted | 10,400 | 4,657 | 2.23× |

Each run used four equal-stake validators and one unpaced SOL transfer client in Buenos Aires. The LAN validators were all in Buenos Aires. The WAN validators ran in Buenos Aires, Singapore, Frankfurt, and Silicon Valley. Both topologies reused the same Buenos Aires RPC ingress. Each validator had a 12-core AMD EPYC 4484PX and 96 GB of RAM. The client had a 16-core EPYC 4564P and 128 GB of RAM.

Finalized TPS counts successful client transfers in blocks that reached finality during a 60-second window after eight seconds of warmup. The 200 ms LAN count was recovered from the stopped ingress validator’s ledger along the finalized parent chain after RPC transaction history was unavailable. The 50, 20, and 10 ms runs used a build that scales the block completion and propagation reserve with slot duration. [Archived throughput](benchmarks/wan-vs-lan/results/throughput.json) · [Timing patch](benchmarks/wan-vs-lan/short-slots.patch)

## Reproduce

Print the archived table from the repository root.

```sh
python3 benchmarks/wan-vs-lan/throughput.py
```

For a fresh measurement, build the pinned validator and transaction client, generate the test genesis, stage the bundles on the validator and client hosts, and run the sweep. The runbook includes the host inventory, deployment commands, and ledger recount procedure. Use the stock validator at 200 and 100 ms and the timing-adjusted build to include 50, 20, and 10 ms. [Build and run instructions](benchmarks/wan-vs-lan/RUN.md) · [Source revisions and binary hashes](benchmarks/wan-vs-lan/results/manifest.json)
