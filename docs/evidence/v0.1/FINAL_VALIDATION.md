# Final validation record

**Date:** 2026-08-24  
**Environment:** Linux/amd64, Go 1.23.2, Intel Xeon Platinum 8272CL

The repository was validated from its own source and deterministic fixture generator with:

```bash
./scripts/reproduce-validation.sh
```

That script completed all of the following successfully:

```text
make clean
go test ./...
go vet ./...
go test -race ./pkg/store ./pkg/runtime ./pkg/index
make build
scas-fixture
scas-eval
go test ./benchmarks -run '^$' -bench BenchmarkChunkers -benchtime=3x -benchmem
```

## Controlled edit evaluation

The generated candidate layer contains a one-byte insertion in a 32 MiB file, unchanged files with reordered tar entries and modified metadata, an unchanged 512 KiB file, and a new tiny file.

| Algorithm | Candidate build | Reusable bytes | Reusable fraction | Average chunk |
|---|---:|---:|---:|---:|
| NSeq-1M | 778.7 ms | 49,911,321 | 98.14% | 1,059,499 B |
| FastCDC | 358.0 ms | 49,721,987 | 97.77% | 1,182,696 B |
| Fixed 1 MiB | 302.5 ms | 20,447,232 | 40.21% | 1,017,119 B |

## Streaming chunk/hash benchmark

| Algorithm | Throughput | Allocations/op |
|---|---:|---:|
| FastCDC | 145.91 MB/s | 32 |
| Fixed 1 MiB | 177.22 MB/s | 35 |
| NSeq-1M scalar | 69.54 MB/s | 33 |

The exact benchmark timings vary with machine load. The stable conclusion is that file-scoped FastCDC preserves nearly all reusable bytes after insertion while the current scalar NSeq implementation is substantially slower; fixed chunking loses most insertion-shift reuse.

## Shipping status

All local correctness, vet, targeted race, build, fixture, evaluation, and benchmark checks passed. The remaining acceptance boundary is environmental rather than missing source code: applying the documented hook to Isaac's full SOCI fork and measuring real containerd/ECR startup behavior on representative images.
