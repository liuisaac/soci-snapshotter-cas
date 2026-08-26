# Performance and selection results

The current release evidence is maintained in the repository root [`BENCHMARKS.md`](../BENCHMARKS.md). Machine-readable medians are in [`benchmarks/results/selection-summary.json`](../benchmarks/results/selection-summary.json), and all retained raw outputs are under [`benchmarks/results`](../benchmarks/results).

The selected production profile is file-scoped normalized FastCDC with:

```text
minimum:          128 KiB
target:           512 KiB
maximum:          2 MiB
whole-file max:   1 MiB
```

Key local medians:

| Measurement | Result |
|---|---:|
| Optimized FastCDC throughput | 884.55 MB/s |
| Same-host v0.1-style FastCDC loop | 420.53 MB/s |
| Controlled candidate reuse | 98.334% |
| Controlled candidate build | 55.89 ms |
| Warm 4 KiB descriptor-cached read | 3.083 µs |
| 16-to-1 coalescing with configured call latency | 12.2× lower measured latency |
| Async 1 MiB foreground publication | 4.8× lower measured foreground time |

These measurements validate local implementation choices. They do not substitute for end-to-end ECR/containerd/SOCI startup measurements on the deployment platform.
