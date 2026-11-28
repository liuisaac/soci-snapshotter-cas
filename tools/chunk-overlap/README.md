# chunk-overlap: how much of image B is already on the node?

This is an offline measurement for the content-addressed chunk cache idea, and nothing in it touches the snapshotter.

For each pair (A already on the node, B being pulled), it works out:

1. Which B layers containerd already shares with A by **chainID**. These are free today, so they are excluded.
2. Of the remaining B layers, how many tar bytes are regular-file payload whose chunk already exists somewhere in A. This is the **overlap beyond chainID**.
3. Disk once B's new layers are fully resident:
   - **today**: background fetch caches spans compressed, so roughly the compressed size of those layers
   - **CAS**: novel uncompressed chunk bytes plus tar meta bytes (headers and padding)

   It also reports the same comparison for the whole pair, with A included.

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
```

Private registries work through the default docker keychain. Mount `~/.docker/config.json` to `/root/.docker/config.json`. All pairs are linux/amd64 (`-platform` changes that).

The raw output, one JSON object per pair, is in `results/`. Field meanings are in the `result` struct in `main.go`.

## Results (2026-11-28)


### ML version bumps

| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | B's new layers disk, CAS ÷ today | Pair node disk, CAS ÷ today |
|---|---:|---:|---:|---:|---:|---:|
| `pytorch/pytorch:2.4.0-cuda12.1-cudnn9-runtime` → `2.4.1-cuda12.1-cudnn9-runtime` | 3.16 | 0/5 layers, 0% | 3.16 | **44.0%** | 1.02× | 1.49× |
| `pytorch/pytorch:2.5.0-cuda12.4-cudnn9-runtime` → `2.5.1-cuda12.4-cudnn9-runtime` | 3.34 | 1/5 layers, 1% | 3.31 | **90.8%** | 0.17× | 0.99× |
| `pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime` → `2.6.0-cuda12.4-cudnn9-runtime` | 3.31 | 1/5 layers, 1% | 3.28 | **61.6%** | 0.68× | 1.24× |
| `vllm/vllm-openai:v0.6.3` → `v0.6.3.post1` | 5.44 | 9/13 layers, 9% | 4.93 | **95.3%** | 0.09× | 1.01× |
| `vllm/vllm-openai:v0.8.4` → `v0.8.5` | 9.04 | 11/25 layers, 45% | 4.96 | **87.9%** | 0.24× | 1.08× |
| `rayproject/ray:2.40.0-py311-gpu` → `2.41.0-py311-gpu` | 6.31 | 12/20 layers, 86% | 0.866 | **68.7%** | 0.63× | 1.34× |
| `ollama/ollama:0.5.7` → `0.5.8` | 1.59 | 0/4 layers, 0% | 1.59 | **61.0%** | 0.79× | 1.36× |

Overlap beyond chainID: min 44.0%, median 68.7%, max 95.3% over 7 pairs.

### Spark / Flink

| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | B's new layers disk, CAS ÷ today | Pair node disk, CAS ÷ today |
|---|---:|---:|---:|---:|---:|---:|
| `apache/spark:3.5.1` → `3.5.2` | 0.537 | 0/11 layers, 0% | 0.537 | **75.9%** | 0.45× | 1.15× |
| `apache/spark:3.5.2-scala2.12-java17-ubuntu` → `3.5.2-scala2.12-java17-python3-ubuntu` | 0.657 | 10/11 layers, 83% | 0.114 | **0.7%** | 2.81× | 1.76× |
| `flink:1.19.0-java11` → `1.19.1-java11` | 0.578 | 0/11 layers, 0% | 0.578 | **63.7%** | 0.47× | 0.87× |
| `flink:1.20.0-scala_2.12-java11` → `1.20.0-scala_2.12-java17` | 0.578 | 1/11 layers, 5% | 0.549 | **80.1%** | 0.26× | 0.78× |

Overlap beyond chainID: min 0.7%, median 69.8%, max 80.1% over 4 pairs.

### CI-rebuilt microservices

| A → B | B compressed GB | chainID-shared | Not shared, compressed GB | Overlap beyond chainID | B's new layers disk, CAS ÷ today | Pair node disk, CAS ÷ today |
|---|---:|---:|---:|---:|---:|---:|
| `grafana/grafana:11.2.0` → `11.2.1` | 0.128 | 1/10 layers, 3% | 0.125 | **45.0%** | 2.10× | 2.93× |
| `prom/prometheus:v2.54.0` → `v2.54.1` | 0.108 | 2/12 layers, 1% | 0.107 | **18.5%** | 2.07× | 2.31× |
| `temporalio/server:1.25.0` → `1.25.1` | 0.147 | 3/17 layers, 9% | 0.134 | **30.8%** | 1.61× | 1.95× |
| `python:3.12.10-slim-bookworm` → `3.12.11-slim-bookworm` | 0.045 | 0/4 layers, 0% | 0.045 | **59.3%** | 1.16× | 1.98× |
| `nginx:1.29.0` → `1.29.1` | 0.072 | 0/7 layers, 0% | 0.072 | **72.2%** | 0.76× | 1.73× |
| `traefik:v3.4.0` → `v3.4.1` | 0.058 | 1/4 layers, 6% | 0.055 | **12.1%** | 3.49× | 3.68× |

Overlap beyond chainID: min 12.1%, median 37.9%, max 72.2% over 6 pairs.

## What the numbers say

- **ML version bumps clear the 20% bar easily.** Overlap beyond chainID is 44–95% (median 69%) on 3–10 GB images. chainID dedupe barely helps there: PyTorch shared 0–1% of compressed bytes by chainID, because the CUDA and conda layers are rebuilt every release. vLLM and Ray share more by chainID (9–86%), but most of what's left still overlaps.
- **The Spark control behaves as expected.** `-python3` on the same Spark build shares 83% by chainID, and only 0.7% of the rest overlaps, because that rest is genuinely new content (the Python install). Version bumps of Spark and Flink overlap 64–80%.
- **Microservices are mixed.** The median is 38%. Go static binaries rebuilt per release (traefik 12%, prometheus 19%) fall under the bar. Debian-based images (nginx 72%, python 59%) are above it.
- **Disk is the problem.** Storing chunks uncompressed costs about 1.3–4× the compressed bytes. For B's new layers alone, the CAS is smaller than today only when overlap is high (ML 0.09–1.02×). **For the pair as a whole, the CAS uses about as much disk as today or more in 15 of 17 pairs** (ML 0.99–1.49×, services 1.7–3.7×), because A's chunks are stored uncompressed too. Only Flink came out ahead (0.78–0.87×). That breaks the "limited extra disk" constraint unless chunks are compressed at rest.
- **"Same blob, new chain" exists.** It happened in all three PyTorch pairs, in Spark 3.5.2 and in Ray. That's one layer each that soci fetches again today, and a key on layer digest alone would save it.

## Caveats

- Overlap is an **upper bound on registry savings**. Realising it needs fetches finer than the 4 MiB span (block-granular entry). Any slop around blocks comes out of this number.
- "Today" disk assumes the background fetcher has fetched the whole layer (compressed). Spans that were read on demand are stored uncompressed today, so today's real number sits between compressed and uncompressed.
- The CAS disk figure counts meta bytes raw. The design gzips them in the artifact but mmaps them raw.
- ghcr.io, nvcr.io and quay.io pairs (TGI, Triton, Argo CD) are listed but commented out in `pairs.txt`. The sandbox these results came from only reached Docker Hub. tensorflow 2.17.1-gpu doesn't exist as a tag, so it was dropped.
- Each pair is one A on the node. Real nodes hold several images, which can only raise overlap.

## Next measurement worth adding

Add per-chunk compression at rest: zstd each novel chunk and report CAS disk with it. That decides whether the disk constraint can be met at all.
