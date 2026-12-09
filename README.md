# WAN vs. LAN

## Results

![LAN and WAN finalized throughput and client-observed finality latency at five slot targets. The latency panel shows p50 and p95.](wan-vs-lan.png)

Each run used four equal-stake validators and one unpaced SOL transfer client in Buenos Aires. The LAN validators were all in Buenos Aires. The WAN validators ran in Buenos Aires, Singapore, Frankfurt, and Silicon Valley. Both topologies reused the same Buenos Aires RPC ingress. Each validator had a 12-core AMD EPYC 4484PX and 96 GB of RAM. The client had a 16-core EPYC 4564P and 128 GB of RAM.

### Finalized throughput

Each row shows the published LAN and WAN trial pair for that slot target.

| Slot target | Agave build | LAN finalized TPS | WAN finalized TPS | LAN / WAN |
| ---: | --- | ---: | ---: | ---: |
| 200 ms | Stock | 26,522 | 11,694 | 2.27× |
| 100 ms | Stock | 48,574 | 10,148 | 4.79× |
| 50 ms | Timing-adjusted | 32,546 | 10,644 | 3.06× |
| 20 ms | Timing-adjusted | 21,773 | 6,367 | 3.42× |
| 10 ms | Timing-adjusted | 10,400 | 4,657 | 2.23× |

Each measurement window ran for 60 seconds after eight seconds of warmup. The 200 ms LAN count came from the stopped ingress validator’s finalized parent chain after RPC transaction history was unavailable. The 50, 20, and 10 ms runs used a build that scales the block completion and propagation reserve with slot duration. [Archived throughput](benchmarks/wan-vs-lan/results/throughput.json) · [Timing patch](benchmarks/wan-vs-lan/short-slots.patch)

### Client-observed finality latency

Latency runs from client dispatch to the first successful finalized status observed over RPC. The table uses the same trials as the throughput table. It counts samples dispatched during each measurement window that reached that status within the observation period, including ten seconds of follow-up. RPC polling adds observation delay. [Archived latency data](benchmarks/wan-vs-lan/results/latency.json) · [Sampling and timing code](benchmarks/wan-vs-lan/observe.py)

| Slot target | LAN p50 / p95 / p99 (s) | LAN finalized / sampled | WAN p50 / p95 / p99 (s) | WAN finalized / sampled |
| ---: | ---: | ---: | ---: | ---: |
| 200 ms | 2.29 / 4.63 / 5.25 | 1,605 / 19,084 | 0.63 / 4.90 / 5.64 | 752 / 2,720 |
| 100 ms | 1.59 / 4.20 / 5.77 | 3,085 / 19,517 | 0.94 / 5.09 / 5.79 | 666 / 3,045 |
| 50 ms | 2.03 / 4.36 / 5.11 | 2,093 / 20,129 | 1.13 / 3.11 / 3.19 | 598 / 3,341 |
| 20 ms | 1.67 / 5.85 / 8.00 | 1,249 / 19,875 | 1.14 / 4.71 / 4.82 | 377 / 4,750 |
| 10 ms | 1.50 / 4.84 / 5.42 | 578 / 19,748 | 1.11 / 2.67 / 4.68 | 285 / 5,054 |

The LAN’s higher median finality latency came under heavier load. The unpaced client sent more transactions on LAN, and LAN finalized more transfers per second at every slot target. Queueing under that heavier load may explain part of the latency difference.

## Reproduce

Regenerate the figure from the archived comparison data with Matplotlib installed.

```sh
python3 benchmarks/wan-vs-lan/plot.py
```

Print the published throughput table.

```sh
python3 benchmarks/wan-vs-lan/throughput.py
```

For a fresh comparison, build the pinned validator and transaction client, generate the test genesis, and stage the bundles on the validator and client hosts. Use the stock validator at 200 and 100 ms and the timing-adjusted build to include 50, 20, and 10 ms. Each trial saves throughput and latency statistics in `summary.json` and individual client observations in `samples.json`. [Build and run instructions](benchmarks/wan-vs-lan/RUN.md) · [Source revisions and binary hashes](benchmarks/wan-vs-lan/results/manifest.json)
