# chunk-overlap: how much of image B is already on the node?

This is an offline measurement for the content-addressed chunk cache idea, and nothing in it touches the snapshotter.

For each pair (A already on the node, B being pulled), it works out:

1. Which B layers containerd already shares with A by **chainID**. These are free today, so they are excluded.
2. Of the remaining B layers, how many tar bytes are regular-file payload whose chunk already exists somewhere in A. This is the **overlap beyond chainID**.
3. Disk once everything is fully resident:
   - **today**: background fetch caches spans compressed, so roughly the compressed size of those layers
   - **CAS raw**: unique uncompressed chunk bytes plus tar meta bytes (headers and padding)
   - **CAS zstd**: the same, with every chunk and the meta zstd-compressed at rest (level 3, `klauspost/compress`). Every chunk is round-tripped to check it.

   It reports this for B's new layers and for the whole pair (A included), which is the number that matters on a node.
4. Fetch cost of B's new layers with A resident, if a fetch could start and stop every 4 MiB (today's span size), 1 MiB, 256 KiB or 64 KiB (about one deflate block). It reports bytes and range requests, with adjacent units coalesced into one request, in two cases: tar headers carried in the index, or headers fetched from the registry.
5. CPU per GB for SHA-256, zstd encode and zstd decode.

`-latency IMAGE` times sequential range GETs of 64 KiB to 4 MiB against the image's largest blob.

Every layer is streamed from the registry, decompressed in memory and hashed. Nothing is written to disk.

## Chunking policy

This is the policy from the fork's design doc, section 5:

| Bytes | Chunked as |
|---|---|
| Regular files < 16 KiB | Payloads packed in tar order per layer, FastCDC 16/64/256 KiB |
| Regular files 16 KiB – 1 MiB | One chunk per file |
| Regular files > 1 MiB | FastCDC 128 KiB / 512 KiB / 2 MiB, restarted per file |
| Everything else (headers, PAX, padding, trailer) | Not chunked; counted as meta |

FastCDC is normalized (level 2) with a gear table derived from SHA-256 (`main.go`). The exact table doesn't matter as long as A and B use the same one.

Sanity check: python 3.12.10 → 3.12.11 gives 61.5% of payload, against 61.8% in the fork's `experiment/results.txt`.

## Run it

```sh
docker build -t chunkoverlap .
docker run --rm chunkoverlap -a nginx:1.29.0 -b nginx:1.29.1          # one pair
mkdir -p results && docker run --rm -v "$PWD/results:/work/results" \
  --entrypoint /work/run.sh chunkoverlap                               # every pair in pairs.txt
docker run --rm -v "$PWD/results:/work/results" \
  --entrypoint python3 chunkoverlap summarize.py results              # the tables below
docker run --rm chunkoverlap -latency nginx:1.29.1 >> results/latency.jsonl  # range-request latency
```

Private registries work through the default docker keychain. Mount `~/.docker/config.json` to `/root/.docker/config.json`. All pairs are linux/amd64 (`-platform` changes that).

The raw output, one JSON object per pair, is in `results/`. Field meanings are in the `result` struct in `main.go`.

## Results (2026-11-28)

These come from a 4-vCPU cloud VM that reaches registries through an HTTPS proxy. Overlap numbers matched the first run byte for byte. CPU and latency figures are specific to this machine.


### ML version bumps

| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | Pair node disk, raw CAS ÷ today | Pair node disk, zstd CAS ÷ today |
|---|---:|---:|---:|---:|---:|---:|
| `pytorch/pytorch:2.4.0-cuda12.1-cudnn9-runtime` → `2.4.1-cuda12.1-cudnn9-runtime` | 3.16 | 0/5 layers, 0% | 3.16 | **44.0%** | 1.49× | **0.69×** |
| `pytorch/pytorch:2.5.0-cuda12.4-cudnn9-runtime` → `2.5.1-cuda12.4-cudnn9-runtime` | 3.34 | 1/5 layers, 1% | 3.31 | **90.8%** | 0.99× | **0.51×** |
| `pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime` → `2.6.0-cuda12.4-cudnn9-runtime` | 3.31 | 1/5 layers, 1% | 3.28 | **61.6%** | 1.24× | **0.61×** |
| `vllm/vllm-openai:v0.6.3` → `v0.6.3.post1` | 5.44 | 9/13 layers, 9% | 4.93 | **95.3%** | 1.01× | **0.52×** |
| `vllm/vllm-openai:v0.8.4` → `v0.8.5` | 9.04 | 11/25 layers, 45% | 4.96 | **87.9%** | 1.08× | **0.49×** |
| `rayproject/ray:2.40.0-py311-gpu` → `2.41.0-py311-gpu` | 6.31 | 12/20 layers, 86% | 0.866 | **68.7%** | 1.34× | **0.65×** |
| `ollama/ollama:0.5.7` → `0.5.8` | 1.59 | 0/4 layers, 0% | 1.59 | **61.0%** | 1.36× | **0.59×** |

Overlap beyond chainID: min 44.0%, median 68.7%, max 95.3% over 7 pairs.
Pair node disk with zstd at rest: min 0.49×, median 0.59×, max 0.69× of today.

Registry bytes (% of today) and range requests for B's new layers with A resident, if a fetch could start and stop every N bytes. 'carried' = tar headers shipped in the index; 'fetched' = headers come from the registry.

| B | Today reqs | 4096 KiB carried / fetched | 1024 KiB carried / fetched | 256 KiB carried / fetched | 64 KiB carried / fetched |
|---|---:|---:|---:|---:|---:|
| `pytorch/pytorch:2.4.1-cuda12.1-cudnn9-runtime` | 1430 | 68% (54) / 69% (48) | 63% (149) / 64% (146) | 59% (410) / 60% (409) | 57% (678) / 59% (687) |
| `pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime` | 1460 | 17% (60) / 23% (68) | 13% (94) / 18% (111) | 11% (233) / 15% (304) | 10% (474) / 13% (840) |
| `pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime` | 1441 | 45% (29) / 46% (37) | 42% (79) / 43% (83) | 41% (208) / 41% (204) | 39% (494) / 40% (464) |
| `vllm/vllm-openai:v0.6.3.post1` | 2182 | 9% (46) / 12% (72) | 7% (70) / 9% (108) | 6% (172) / 7% (227) | 5% (716) / 6% (713) |
| `vllm/vllm-openai:v0.8.5` | 2425 | 14% (37) / 26% (116) | 13% (77) / 21% (235) | 12% (148) / 18% (579) | 12% (200) / 16% (1438) |
| `rayproject/ray:2.41.0-py311-gpu` | 519 | 56% (43) / 81% (38) | 49% (89) / 70% (141) | 44% (202) / 60% (433) | 41% (535) / 52% (1470) |
| `ollama/ollama:0.5.8` | 781 | 48% (56) / 48% (59) | 42% (62) / 42% (65) | 40% (146) / 40% (151) | 39% (181) / 39% (185) |

CPU per GB of chunk data (median over pairs, this machine): sha256 0.68s, zstd encode 8.58s, zstd decode 1.75s; zstd ratio 1.90×.

### Spark / Flink

| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | Pair node disk, raw CAS ÷ today | Pair node disk, zstd CAS ÷ today |
|---|---:|---:|---:|---:|---:|---:|
| `apache/spark:3.5.1` → `3.5.2` | 0.537 | 0/11 layers, 0% | 0.537 | **75.9%** | 1.15× | **0.61×** |
| `apache/spark:3.5.2-scala2.12-java17-ubuntu` → `3.5.2-scala2.12-java17-python3-ubuntu` | 0.657 | 10/11 layers, 83% | 0.114 | **0.7%** | 1.76× | **1.00×** |
| `flink:1.19.0-java11` → `1.19.1-java11` | 0.578 | 0/11 layers, 0% | 0.578 | **63.7%** | 0.87× | **0.60×** |
| `flink:1.20.0-scala_2.12-java11` → `1.20.0-scala_2.12-java17` | 0.578 | 1/11 layers, 5% | 0.549 | **80.1%** | 0.78× | **0.50×** |

Overlap beyond chainID: min 0.7%, median 69.8%, max 80.1% over 4 pairs.
Pair node disk with zstd at rest: min 0.50×, median 0.60×, max 1.00× of today.

Registry bytes (% of today) and range requests for B's new layers with A resident, if a fetch could start and stop every N bytes. 'carried' = tar headers shipped in the index; 'fetched' = headers come from the registry.

| B | Today reqs | 4096 KiB carried / fetched | 1024 KiB carried / fetched | 256 KiB carried / fetched | 64 KiB carried / fetched |
|---|---:|---:|---:|---:|---:|
| `apache/spark:3.5.2` | 245 | 43% (30) / 67% (35) | 33% (64) / 53% (88) | 27% (113) / 39% (231) | 24% (227) / 32% (538) |
| `apache/spark:3.5.2-scala2.12-java17-python3-ubuntu` | 78 | 100% (1) / 100% (1) | 100% (1) / 100% (1) | 100% (3) / 100% (2) | 99% (5) / 100% (5) |
| `flink:1.19.1-java11` | 198 | 61% (28) / 62% (29) | 45% (62) / 48% (62) | 39% (95) / 42% (114) | 37% (142) / 39% (230) |
| `flink:1.20.0-scala_2.12-java17` | 178 | 11% (6) / 22% (22) | 10% (10) / 15% (31) | 9% (15) / 12% (61) | 9% (21) / 10% (111) |

CPU per GB of chunk data (median over pairs, this machine): sha256 0.70s, zstd encode 8.25s, zstd decode 1.30s; zstd ratio 1.60×.

### CI-rebuilt microservices

| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | Pair node disk, raw CAS ÷ today | Pair node disk, zstd CAS ÷ today |
|---|---:|---:|---:|---:|---:|---:|
| `grafana/grafana:11.2.0` → `11.2.1` | 0.128 | 1/10 layers, 3% | 0.125 | **45.0%** | 2.93× | **0.79×** |
| `prom/prometheus:v2.54.0` → `v2.54.1` | 0.108 | 2/12 layers, 1% | 0.107 | **18.5%** | 2.31× | **0.94×** |
| `temporalio/server:1.25.0` → `1.25.1` | 0.147 | 3/17 layers, 9% | 0.134 | **30.8%** | 1.95× | **0.85×** |
| `python:3.12.10-slim-bookworm` → `3.12.11-slim-bookworm` | 0.045 | 0/4 layers, 0% | 0.045 | **59.3%** | 1.98× | **0.75×** |
| `nginx:1.29.0` → `1.29.1` | 0.072 | 0/7 layers, 0% | 0.072 | **72.2%** | 1.73× | **0.67×** |
| `traefik:v3.4.0` → `v3.4.1` | 0.058 | 1/4 layers, 6% | 0.055 | **12.1%** | 3.68× | **0.93×** |

Overlap beyond chainID: min 12.1%, median 37.9%, max 72.2% over 6 pairs.
Pair node disk with zstd at rest: min 0.67×, median 0.82×, max 0.94× of today.

Registry bytes (% of today) and range requests for B's new layers with A resident, if a fetch could start and stop every N bytes. 'carried' = tar headers shipped in the index; 'fetched' = headers come from the registry.

| B | Today reqs | 4096 KiB carried / fetched | 1024 KiB carried / fetched | 256 KiB carried / fetched | 64 KiB carried / fetched |
|---|---:|---:|---:|---:|---:|
| `grafana/grafana:11.2.1` | 122 | 81% (12) / 92% (13) | 69% (29) / 82% (31) | 60% (74) / 72% (84) | 56% (108) / 65% (212) |
| `prom/prometheus:v2.54.1` | 74 | 91% (4) / 92% (13) | 85% (9) / 85% (18) | 83% (14) / 83% (23) | 82% (14) / 82% (23) |
| `temporalio/server:1.25.1` | 86 | 80% (9) / 83% (19) | 70% (14) / 71% (25) | 68% (15) / 68% (26) | 67% (15) / 67% (26) |
| `python:3.12.11-slim-bookworm` | 33 | 100% (3) / 100% (4) | 79% (20) / 98% (6) | 56% (49) / 86% (27) | 45% (91) / 73% (149) |
| `nginx:1.29.1` | 53 | 68% (7) / 81% (9) | 51% (21) / 67% (17) | 36% (48) / 53% (53) | 30% (78) / 43% (161) |
| `traefik:v3.4.1` | 54 | 93% (3) / 94% (5) | 90% (4) / 91% (6) | 88% (7) / 89% (9) | 88% (8) / 89% (11) |

CPU per GB of chunk data (median over pairs, this machine): sha256 0.69s, zstd encode 8.71s, zstd decode 1.83s; zstd ratio 2.57×.

### Range-request latency (sequential, median of 15)

| Image (largest layer) | 64 KiB | 256 KiB | 1 MiB | 4 MiB |
|---|---:|---:|---:|---:|
| `nginx:1.29.1` | 82 ms (1 MB/s) | 66 ms (4 MB/s) | 69 ms (15 MB/s) | 206 ms (20 MB/s) |
| `pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime` | 42 ms (2 MB/s) | 43 ms (6 MB/s) | 60 ms (17 MB/s) | 173 ms (24 MB/s) |
| `flink:1.19.1-java11` | 188 ms (0 MB/s) | 184 ms (1 MB/s) | 182 ms (6 MB/s) | 182 ms (23 MB/s) |


## What the numbers say

1. **Overlap.** ML version bumps overlap 44–95% beyond chainID (median 69%), Spark and Flink bumps 64–80%, microservices 12–72% (median 38%). Go static binaries (traefik 12%, prometheus 19%) fall under a 20% bar. The Spark `-python3` control shares 83% by chainID and only 0.7% of the rest, as expected.
2. **Disk passes only with compression at rest.** Raw chunks used more disk than today in 14 of 17 pairs. With zstd per chunk, **every pair is at or below today's disk**: ML 0.49–0.69×, Spark/Flink 0.50–1.00×, services 0.67–0.94×. That's because zstd level 3 on a chunk compresses better than gzip did on the whole layer, and dedupe then adds to that. So zstd at rest is a requirement, not an option.
3. **CPU is the new cost.** zstd encode was about 8.5 s per GB per core here (roughly 115 MB/s), decode 1.3–1.8 s per GB, and SHA-256 0.7 s per GB. Today soci writes fetched spans to disk as they arrive. A CAS has to hash and compress every new chunk, so a cold 6 GB uncompressed ML image costs about 50 core-seconds of zstd plus about 4 of SHA-256. Spread that over the background fetch and cap it with a small worker pool, or use a faster level. Measure the end-to-end effect on a real node before claiming no regression.
4. **Fetch granularity matters less for ML than the fork's design assumed.** For ML, most of the saving shows up at today's 4 MiB span size, because reused content sits in large files: pytorch fetches 45% of today at 4 MiB and 39% at 64 KiB, vllm 9% and 5%. Headers barely change anything there. Debian-based services need finer entry and carried headers to see the saving (nginx 81% → 30%, python 100% → 45%). **An ML-first prototype could keep span-granular fetch** and skip spans whose chunks are all resident. That avoids block tables and inflate-with-dictionary for the first version.
5. **Range requests.** soci today sends one GET per span. With coalescing, 4 MiB and 1 MiB units always needed fewer requests than today. At 64 KiB with headers fetched, several services and Ray need 1.7–4.5× today's request count. Each request costs a 40–190 ms floor here (64 KiB took as long as 256 KiB). So 256 KiB–1 MiB is the sweet spot, and finer entry needs coalescing to pay off.

## Feasibility checks still open

These can still sink it, and none of them can be run offline:
- **Time to ready, p50/p99, on a real node.** That's what soci is judged on. Item 4 says ML could get it without new fetch machinery, so this is the next measurement.
- **Peak RSS** during a 30-layer pull, main vs prototype, with all compress, hash and inflate buffers under one cap. See `SPAN_MANAGER_MEMORY.md`.
- **Publisher-side cost.** The size of the extra index artifact and the extra `soci create` time.
- **Your own registries.** ghcr.io, nvcr.io and quay.io pairs (TGI, Triton, Argo CD) are commented out in `pairs.txt` because the VM these results came from only reached Docker Hub. Real nodes also hold several images at once, which can only raise overlap.

## Caveats

- Overlap is an **upper bound** on registry savings. The fetch table is the realisable estimate per unit size. Its compressed bytes are the layer's compression ratio applied to uncompressed units.
- "Today" disk assumes the background fetcher has fetched the whole layer (compressed). Spans read on demand are stored uncompressed today, so today's real number is somewhat higher.
- A chunk duplicated within B is counted as fetched again in the fetch table, which is conservative.
- CPU numbers are wall time per call across concurrent goroutines, so treat them as upper bounds.
- tensorflow `2.17.1-gpu` doesn't exist as a tag, so it was dropped.
