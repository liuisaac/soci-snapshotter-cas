# Performance benchmark results

Release: **0.2.0-performance**  
Benchmark host: Linux/amd64, AMD EPYC 9V74, Go toolchain recorded in `benchmarks/results/environment.txt`.

These measurements select the default implementation in this repository. They are reproducible local results, not claims about SageMaker, ECR, storage media, or production image families that were not available in this environment.

## Selected production profile

```text
scope:                 independent chunking per regular file
whole-file objects:    files through 1 MiB
algorithm:             normalized FastCDC
minimum chunk:         128 KiB
target chunk:          512 KiB
maximum chunk:         2 MiB
digest:                SHA-256 in the boundary-discovery pass
index:                 sparse, checksummed, mmap-backed
cold fallback:         adjacent misses coalesced
cache publication:     bounded asynchronous queue available
warm local objects:    optional LRU descriptor cache
cache eviction:        byte-capped LRU-2
```

## 1. FastCDC hot-loop optimization

The benchmark compares the v0.1-style interface-dispatched byte loop against the optimized region scanner on the same 32 MiB deterministic input. Both compute SHA-256 and produce identical boundaries; equivalence is enforced by `TestOptimizedFastCDCMatchesReference`.

| Implementation | Median throughput | Observed range | Relative median |
|---|---:|---:|---:|
| v0.1 reference loop | 420.53 MB/s | 415.42–435.80 MB/s | 1.00× |
| **optimized FastCDC** | **884.55 MB/s** | **832.08–937.64 MB/s** | **2.10×** |

The optimized path separates strict and loose normalization regions, skips the guaranteed minimum region in bulk, performs four unrolled Gear tests per loop body, and reuses a streaming buffer.

Raw output: `benchmarks/results/fastcdc-before-after.txt`.

## 2. Chunker comparison

Median/representative streaming results over the same 32 MiB input:

| Profile | Median throughput | Role |
|---|---:|---|
| Fixed 512 KiB | 1,486.50 MB/s | speed-only control; rejected for edit stability |
| FastCDC 256 KiB target | 875.75 MB/s | highest reuse, excessive object count |
| **FastCDC 512 KiB target** | **829.62 MB/s** | **selected balance** |
| FastCDC 1 MiB target | 893.93 MB/s | lower object count, lower reuse |
| NSeq-1M scalar | 129.31 MB/s | research option; rejected as default |

Raw output: `benchmarks/results/chunker-profiles.txt`.

## 3. Controlled cross-version reuse

The deterministic layer pair contains a 16 MiB unchanged file whose order and metadata change, a 32 MiB file receiving a one-byte insertion at 3 MiB, an unchanged 512 KiB file, and a new tiny file. Medians are from three runs.

| Algorithm/profile | Candidate build | Reusable bytes | Reusable fraction | Entries |
|---|---:|---:|---:|---:|
| **FastCDC 512 KiB** | **55.89 ms** | **50,008,744** | **98.334%** | 88 |
| NSeq-1M | 391.92 ms | 49,911,321 | 98.143% | 48 |
| Fixed 512 KiB | 33.79 ms | 20,447,232 | 40.206% | 98 |

FastCDC is approximately 7.0× faster than scalar NSeq on candidate construction here while also reusing slightly more bytes under the selected smaller target. Fixed chunking is fast but loses most changed-file reuse after an insertion.

Raw outputs: `benchmarks/results/algorithms-1.json` through `algorithms-3.json` and `selection-summary.json`.

## 4. FastCDC target-size grid

| Target | Candidate build | Reusable fraction | Entries | Average chunk |
|---:|---:|---:|---:|---:|
| 256 KiB | 55.66 ms | 98.964% | 176 | 288,954 B |
| **512 KiB** | **57.03 ms** | **98.334%** | **88** | **577,908 B** |
| 1 MiB | 57.12 ms | 97.770% | 43 | 1,182,696 B |
| 2 MiB | 64.41 ms | 92.080% | 22 | 2,311,634 B |

The 512 KiB profile is the practical knee:

- Moving to 256 KiB adds only 0.63 percentage points of reuse but doubles object/index count from 88 to 176.
- Moving to 1 MiB halves object count again but loses 0.56 percentage points of reuse.
- In the warm sequential test, 512 KiB had a median 484.5 µs for 8 MiB versus 523.6 µs at 256 KiB, while using 22 rather than 38 allocations.

Raw outputs: `benchmarks/results/fastcdc-target-grid.jsonl`, `selection-summary.json`, and `warm-sequential-by-chunk.txt`.

## 5. Runtime data path

### Warm 4 KiB reads

| Store mode | Median latency | Allocations/op | Improvement |
|---|---:|---:|---:|
| open/close per read | 5.452 µs | 10 | 1.00× |
| **descriptor cache** | **3.083 µs** | **7** | **1.77×** |

### Cold miss coalescing

Sixteen adjacent 512 KiB misses are converted into one 8 MiB backing read. With a configured 100 µs delay per backing call, the measured medians were:

| Path | Backing calls | Median latency |
|---|---:|---:|
| segmented legacy behavior | 16 | 17.95 ms |
| **coalesced behavior** | **1** | **1.47 ms** |

That is approximately **12.2× lower measured latency** in this simulated per-call-latency workload. With a pure memory backing, coalescing adds a small planning cost; the optimization is intended for registry/span paths where each call has nontrivial overhead.

### Foreground publication

For a 1 MiB object:

| Publication path | Median foreground latency |
|---|---:|
| synchronous verified store write | 891 µs |
| **bounded async submission** | **185 µs** |

Async submission reduced measured foreground time by approximately **4.8×**. Accepted work is still digest-verified and atomically published by background workers. Queue saturation drops cache work, never application data.

Raw outputs: `benchmarks/results/runtime-paths.txt` and `coalescing-comparison.txt`.

## 6. Correctness and validation

The release was validated with:

```bash
go test ./...
go vet ./...
go test -race ./pkg/store ./pkg/runtime ./pkg/index ./pkg/chunker
make clean build
```

Important performance-path correctness checks include:

- optimized/reference FastCDC boundary and digest equivalence;
- exact chunk coverage and configured bounds;
- file-scoped invariance after file reorder and metadata changes;
- insertion resynchronization;
- sparse index checksum/corruption rejection;
- one-read coalescing for adjacent misses;
- no completion fetch for partial chunks;
- asynchronous publication and duplicate suppression;
- descriptor-cache bounds and safe handle-local seek positions;
- cache corruption fallback to the ordinary backing path.

## Reproduction

```bash
./scripts/run-performance-suite.sh
```

Run the same suite on the deployment CPU and, most importantly, run `scas-eval` on representative image-version pairs before production rollout.
