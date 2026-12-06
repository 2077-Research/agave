# WAN vs. LAN performance

Four equal-stake Agave validators processed simple SOL transfers from Anza’s unpaced transaction-bench client. On the LAN, all four validators were in Buenos Aires. On the WAN, one validator stayed in Buenos Aires and the others ran in Singapore, Frankfurt and Silicon Valley. The dedicated client used the same Buenos Aires RPC validator in both topologies. Anza sent transactions to the current leader over QUIC.

Each validator had a 12-core AMD EPYC 4484PX and 96 GB of RAM. The client had a 16-core EPYC 4564P and 128 GB of RAM.

## Finalized throughput

Each row pairs the peak observed LAN throughput at that slot target with the corresponding WAN result. End-to-end TPS counts successful client transfers in blocks that reached finality during a 60-second window after eight seconds of warmup.

| Slot target | Agave build | LAN finalized TPS | WAN finalized TPS | LAN / WAN |
|---:|---|---:|---:|---:|
| 200 ms | Stock | 26,522 | 11,694 | 2.27× |
| 100 ms | Stock | 48,574 | 10,148 | 4.79× |
| 50 ms | Timing-adjusted | 32,546 | 10,644 | 3.06× |
| 20 ms | Timing-adjusted | 21,773 | 6,367 | 3.42× |
| 10 ms | Timing-adjusted | 10,400 | 4,657 | 2.23× |

For the 200 ms LAN result, RPC transaction history was unavailable during the count. We recovered the count from the stopped ingress validator's ledger by following the finalized parent chain between the original measurement roots.

In the reported 100 ms pair, the unpaced client logged 23.85 million successful QUIC sends on LAN and 3.57 million on WAN over the full generator runs.

The 200 and 100 ms targets used stock Agave. Stock Agave reserves 56 ms to finish and propagate a block, which consumes the entire first slot of a normal leader turn at the three shorter targets. The 50, 20 and 10 ms targets used a build that scales this reserve with the slot duration. [Timing patch](short-slots.patch)

Print the published throughput table from the repository root.

```sh
python3 benchmarks/wan-vs-lan/throughput.py
```

The Agave revision was `1e809a7adad6b413f70c3e2171ab7a89b4fa9e87`. The Anza transaction-bench revision was `517f005b558b272424c54e5b28cefa1601fb7990`. [Build and run commands](RUN.md) · [Binary and patch hashes](results/manifest.json)
