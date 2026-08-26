# Semantic SOCI CAS — performance release

A buildable semantic content-addressed cache for reusing decompressed regular-file payloads across OCI images and layers while preserving SOCI spans as the compressed network-fetch and inflation unit.

This release is optimized around the empirically selected production profile:

```text
file scope:          reset chunking at every regular-file boundary
whole-file objects:  files through 1 MiB
algorithm:           normalized FastCDC
minimum:             128 KiB
target:              512 KiB
maximum:             2 MiB
digest:              SHA-256
```

Tar headers, padding, metadata-only records, symlinks, and optionally tiny files remain sparse gaps served by the ordinary SOCI path.

## Performance highlights

On the retained Linux/amd64 benchmark host:

- Optimized FastCDC: **884.55 MB/s median**, versus **420.53 MB/s** for the same-host v0.1-style loop (**2.10×**).
- Controlled one-byte-insertion fixture: **98.334% reusable candidate bytes** with the 512 KiB profile.
- Warm 4 KiB reads: descriptor caching reduced median latency from **5.452 µs** to **3.083 µs** (**1.77×**).
- Sixteen adjacent missing chunks become one backing read; with configured per-call latency, measured median latency fell from **17.95 ms** to **1.47 ms** (**12.2×**).
- Bounded asynchronous submission reduced 1 MiB foreground publication time from **891 µs** to **185 µs** (**4.8×**).

See [`BENCHMARKS.md`](BENCHMARKS.md) and [`benchmarks/results`](benchmarks/results) for methodology and raw outputs.

## Implemented data path

```text
BUILD

compressed OCI layer
        |
        v
existing inflate/tar pass
        |
        +------> zTOC/checkpoints
        |
        +------> layer.Sink
                    |
              regular files only
                    |
          whole-file or FastCDC
                    |
           SHA-256 sparse entries
                    |
              mmap-able index

RUNTIME

application read
        |
        v
allocation-reduced sparse plan
        |
        +------> warm digest -> descriptor-cached local pread
        |
        +------> adjacent gaps/misses -> one coalesced SOCI backing read
                                      |
                            complete chunks already present
                                      |
                       bounded asynchronous publication
```

## Main capabilities

- File-scoped semantic chunking, so an edit to one file cannot shift boundaries in another file.
- Whole-file objects through 1 MiB.
- Optimized normalized FastCDC plus NSeq-1M and fixed-size controls.
- SHA-256 in the same pass that finds boundaries.
- Streaming `layer.Sink` for the existing SOCI inflate loop; no second inflation pass is required.
- Sparse, checksummed, source-bound, mmap-backed index.
- Caller-owned `LookupInto` and `PlanInto` hot paths.
- Adjacent miss/gap coalescing.
- No-completion-fetch population: the cache never fetches another span merely to complete an object.
- Bounded async publication with duplicate suppression and fail-open dropping under pressure.
- Trust-domain namespaces, atomic digest-verified publication, quotas, and LRU-2 eviction.
- Optional LRU cache of immutable object descriptors.
- Corruption detection with automatic fallback to stock SOCI behavior.
- Deterministic fixture/evaluation tools and reproducible benchmarks.

## Build and test

```bash
make test
make vet
make race
make build
```

The binaries are written to `bin/`:

```text
scas-index
scas-inspect
scas-eval
scas-read
scas-fixture
```

## Quick usage

Build an index:

```bash
./bin/scas-index \
  -input layer.tar.gz \
  -compression auto \
  -output layer.scasidx
```

Inspect it:

```bash
./bin/scas-inspect -entries layer.scasidx
```

Compare related image-layer versions:

```bash
./bin/scas-eval \
  -base image-v1-layer.tar.gz \
  -candidate image-v2-layer.tar.gz
```

Retune the FastCDC grid on your corpus:

```bash
./bin/scas-eval \
  -base image-v1-layer.tar \
  -candidate image-v2-layer.tar \
  -algorithms fastcdc \
  -min 131072 \
  -target 524288 \
  -max 2097152 \
  -whole-file-max 1048576
```

Reproduce the complete performance suite:

```bash
./scripts/run-performance-suite.sh
```

Exercise the runtime overlay with an uncompressed tar as a deterministic backing reader:

```bash
./bin/scas-read \
  -index layer.scasidx \
  -backing layer.tar \
  -cache /var/lib/soci-semantic-cas \
  -namespace registry.example/team-a \
  -offset 1048576 \
  -length 524288 \
  -output result.bin
```

Production SOCI supplies equivalent backing reads through its span manager.

## Packages

| Package | Responsibility |
|---|---|
| `pkg/chunker` | Optimized FastCDC, NSeq, fixed chunking, streaming SHA-256 |
| `pkg/layer` | Tar-aware semantic parser and one-pass build sink |
| `pkg/index` | Checksummed binary artifact, mmap lookup, `LookupInto` |
| `pkg/store` | Namespaced verified CAS, LRU-2, quotas, descriptor cache |
| `pkg/runtime` | Sparse planning, warm reads, miss coalescing, async publication |
| `pkg/digest` | SHA-256 representation and parsing |

## SOCI integration

The subsystem remains a standalone Go module so the semantic-CAS design can be tested independently. Concrete build/read hook templates are in [`docs/SOCI_INTEGRATION.md`](docs/SOCI_INTEGRATION.md) and [`integration/soci`](integration/soci).

The feature-off invariant remains unchanged: without a semantic index/store, the existing SOCI path behaves as before.

## Deployment boundary

The repository and local performance suite are complete. Real SageMaker/ECR/containerd startup gains remain environment-dependent and must be measured after applying the hooks to the target SOCI fork and running representative image families on the intended nodes.
