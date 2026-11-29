# Handoff: global content-addressed chunk cache for soci-snapshotter

Starting context for a Claude Code session. Written 2026-11-29, summarising the scoping and measurement work from the claude.ai project "soci".

## Rules (read first)

- **Isaac writes every line of the cache code himself.** Your job is to explain, review, find code, run measurements and check claims. Don't write or propose production code for the cache, the span manager, the snapshotter or the zTOC unless he explicitly asks for that specific piece.
- **Work stays on a branch.** Never commit to `main`. No PRs unless he asks.
- **No changes to existing files without asking.** New files in a new directory are fine (for example `tools/chunk-overlap/`).
- Treat earlier AI-written work (the `ai-reference` branch, its design doc and CRITIQUE) as material to verify, not as fact.
- He knows OCI layers, chainIDs and SOCI checkpoints well. Skip the basics and be concise.

## The idea, and what's settled

- **The goal.** A node-global cache keyed by content digest, so bytes of image B that already exist on the node (from image A) aren't fetched again. Upstream discussion: awslabs/soci-snapshotter #1869 (prafgup, sondavidb, liuisaac).
- **Not keyed by `ztoc.SpanDigests`.** Those are SHA-256 of the *compressed* span bytes (`verifySpanContents`, `fs/span-manager/span_manager.go:484`). They only match when the blob is identical, and containerd already shares most of those by chainID.
- **Key: SHA-256 over file payload bytes, file-scoped.** Tar headers, mtimes and paths stay out of the digest, because rebuilds change 50–80% of headers, almost all by mtime.
- **Lifecycle.** A chunk's refcount is the number of live soci-mounted snapshots whose layer references it, and a chunk is deleted at zero. This is the boundary sondavidb said "should solve the garbage collection issue" (#1869, Sep 28).
  - The decrement belongs where today's span cache dies, not in `Remove`. The service always sets async remove (`service/service.go:118`), so `Remove` (`snapshot/snapshot.go:600`) only drops metadata. Bytes go away on `Cleanup` (`:688`) → `cleanupSnapshotDirectory` (`:765`) → `fs.Unmount` (`fs/fs.go:1433`) → `Evict` → `layer.close` (`fs/layer/layer.go:530`) → `SpanManager.Close` → `directoryCache.Close` → `os.RemoveAll` (`cache/cache.go:361`).
  - Pin on a successful mount, never at `Prepare`.
  - Don't trust stored counts. Persist layer → chunk set, rebuild the live set at startup from the snapshotter's `Walk` (as `restoreRemoteSnapshot` does, `snapshot.go:1127`), then sweep.
- **What the maintainer raised.**
  1. Lifecycle and no "keep for x minutes". The refcount above answers this.
  2. Memory is the top priority, because OOM kills tasks.
  3. "Concerns about the span manager and how it specifically retains memory". See below.

## What the span manager holds in memory

Full note with line numbers: `tools/chunk-overlap/SPAN_MANAGER_MEMORY.md` on the `measure-chunk-overlap` branch.

- **Inflate windows.** Each mounted layer keeps a 32 KiB inflate window per 4 MiB span in C memory (`gzip_zinfo.h:86-91`, malloc'd in `blob_to_zinfo`, `gzip_zinfo.c:622-648`). That's about 8 MiB per GB of uncompressed layer, roughly 48 MiB for a PyTorch image. It's held for the whole mount, even after every span is uncompressed.
- **Leak.** `GzipZinfo.Close` (`ztoc/compression/gzip_zinfo.go:69-72`) frees only the struct, not `index->list`, so that memory is never returned. This is open upstream as #2119.
- **Cold-read buffers.** A cold read allocates about 6 MiB per span (`:410` compressed buffer, `:437` uncompressed buffer, `:322` re-read). The returned reader pins the whole 4 MiB span (`:340`, `:350`), and `GetContents` runs one goroutine per span (`:234`). There's no daemon-wide cap.
- **Lingering layers.** Pre-resolved layers that never mount sit in a refcounted LRU of 30 (`fs/layer/layer.go:82,155`) holding all of the above.
- **A quick win to do first.** Fix #2119 and free a span's window once the span is resident. It's small, easy to defend, and answers the maintainer directly.
- **What a CAS adds.** Per-layer chunk index and block table (mmap them). A node-wide digest index and refcounts (keep them on disk, never a Go map). Hash and verify buffers. zstd encoder state (one small pool for the whole daemon). The pitch is one daemon-wide semaphore over every inflate, hash, compress and publish buffer, plus peak-RSS numbers against main.

## Measured results

From `tools/chunk-overlap/` on `measure-chunk-overlap`: 17 Docker Hub pairs, A on the node and B being pulled, layers shared by chainID excluded. Reproducible with the Dockerfile there.

| | ML bumps (PyTorch, vLLM, Ray, Ollama) | Spark/Flink bumps | Microservices |
|---|---|---|---|
| Overlap beyond chainID | 44–95%, median 69% | 64–80% | 12–72%, median 38% (Go static binaries 12–19%) |
| Node disk, raw uncompressed chunks ÷ today | 0.99–1.49× | 0.78–1.15× | 1.7–3.7× |
| Node disk, zstd per chunk ÷ today | **0.49–0.69×** | 0.50–0.61× | 0.67–0.94× |

The control (Spark `-python3` on the same Spark build) shares 83% by chainID and only 0.7% of the rest, which is what you'd expect.

1. **zstd at rest is required.** Today, background fetch stores spans compressed (`FetchSingleSpan` → `fetchAndCacheSpan(id, false)`, `span_manager.go:156`). With raw chunks the node uses more disk than today in 14 of 17 pairs. With zstd per chunk it uses the same or less in all 17.
2. **CPU is the new cost.** On a 4-vCPU cloud VM: zstd level 3 encode about 8.5 s per GB per core, decode 1.3–1.8 s per GB, SHA-256 0.7 s per GB. A cold 6 GB image is about 50 core-seconds of zstd. It needs a capped worker pool, and possibly a faster level.
3. **For ML, fetch granularity barely matters.** Most of the saving appears at today's 4 MiB spans. PyTorch fetches 45% of today's bytes at 4 MiB and 39% at 64 KiB. vLLM: 9% and 5%. An ML-first prototype can keep span fetches and skip spans whose chunks are all resident, with no block table and no inflate-with-dictionary. Debian-based services do need finer entry and carried headers (nginx 81% → 30%).
4. **Range requests.** Each request had a 40–190 ms floor in that environment, and 64 KiB took as long as 256 KiB. Pieces of 256 KiB–1 MiB with coalescing are the sweet spot. Today soci sends one GET per span.
5. **CDC is worth it. Whole-file hashing isn't enough.** Whole-file overlap: pytorch 2.4.1 drops from 44% to 4%, ollama from 61% to 29%, flink 1.19.1 from 64% to 14%, and Go services fall to 0%. Those images each have a few huge files with small edits. Fixed 512 KiB cuts recover only part of it.
6. **Packing small files** changes overlap by about 1 point, but gives 2.5–5× fewer objects on the node.

**Recommended phase 1 chunking.** Every policy keeps 16 KiB–1 MiB files as one object. Files over 1 MiB use normalized FastCDC 128 KiB / 512 KiB / 2 MiB, restarted per file. Files under 16 KiB are packed in tar order with FastCDC 16 / 64 / 256 KiB. Stored chunks are zstd-compressed. Fetches stay at 4 MiB spans for the first version.

## Branches in liuisaac/soci-snapshotter-cas

- **`measure-chunk-overlap`** (this work, no PR). Everything is in `tools/chunk-overlap/`:
  - `main.go`, the measurement tool
  - `Dockerfile`, `run.sh`, `pairs.txt` and `summarize.py`
  - `results/*.jsonl`, the raw results
  - `README.md`, with the method, tables and caveats
  - `SPAN_MANAGER_MEMORY.md`
  - this handoff (`HANDOFF.md`)

  ghcr.io, nvcr.io and quay.io pairs are commented out in `pairs.txt` because the measuring VM only reached Docker Hub. Run those locally.
- **`ai-reference`** (commit `2bbd287`). A prior AI-written implementation behind `[cas] enable`. It has a design doc and a `CRITIQUE.md` in `docs/design-docs/chunk-cache/`, plus `cas/`, `fs/span-manager/cas.go` and `ztoc/compression/gzip_blocks.c`. Use it as reference only. Known issue: its design doc claims "pinned tier ≤ today" disk, which is false without compression at rest (point 1 above).
- **`semantic-soci-cas-0.2.0`** (commit `1d92c4c`, Aug 2026). Isaac's earlier standalone CAS library (`pkg/chunker`, `pkg/index`, `pkg/store`, `pkg/runtime`, `cmd/scas-*`). It's file-scoped FastCDC with a 512 KiB target and no small-file packing. The profile was chosen on a synthetic one-byte-insertion fixture. The real-image measurements agree with CDC.
- Also present: `cas-rfc` and `ai-reference-scaffold` (not reviewed).

## Code to know deeply (upstream awslabs/soci-snapshotter at `0f4344c`)

The full reading map is in `/mnt/project-files/soci-cas/scoping.md` (section 3). Key entry points:

- `fs/span-manager/span.go`: span states. `setState` validates and then stores, it isn't a compare-and-swap, so every transition relies on `s.mu`.
- `fs/span-manager/span_manager.go`: `New` :76, `FetchSingleSpan` :156, `GetContents` :223, `getSpanContent` :295 (the hook point for a cache lookup), `fetchAndCacheSpan` :359 (the hook point for publishing), `addSpanToCache` / `getSpanFromCache` :454/:474 (key is the `spanID` as a string), `Close` :498.
- `ztoc/ztoc.go` `FileMetadata` :72. There's no per-file content digest, so chunk digests must come from the publisher, as a new artifact or a zTOC change at `soci create`.
- `fs/reader/reader.go` `Verify` :194, which reads tar headers through the span manager on first open.
- `fs/layer/layer.go` `Resolve` :254 (per-layer `newCache` via `MkdirTemp` :289), `close` :530.
- `snapshot/snapshot.go` `Remove` :600, `Cleanup` :688, `restoreRemoteSnapshot` :1127.
- `cache/cache.go`: `directoryCache` and the `Direct()` option.
- Outside soci:
  - containerd `core/metadata/gc.go` and `core/metadata/snapshot.go` (`garbageCollect`: snapshotter Remove, then Cleanup)
  - containerd CRI `image_remove.go`
  - kubelet `pkg/kubelet/images/image_gc_manager.go` (high 85% / low 80%, min age 2 min, runs every 5 min)

## Open questions and checks still to run

1. **Time to ready, p50/p99, on a real node.** That's what soci is judged on, and nobody has measured it.
2. **Peak RSS** during a 30-layer pull, main vs prototype, with every buffer under one cap.
3. **The maintainer's view** on a new publisher-side index artifact versus a zTOC change, plus the cost in artifact size and `soci create` time.
4. **Crash consistency.** Today's span cache doesn't survive a daemon restart (a fresh `MkdirTemp` per Resolve), and nothing sweeps old `spancache/` dirs after a crash. A persistent store adds warm restarts but needs reconcile at startup.
5. **Pin racing delete-at-zero.** It needs one lock or a per-chunk state, and a pin that fails becomes a normal miss.
6. **Namespace scoping.** A store shared across namespaces leaks whether a digest exists (a hash oracle), so scope it per containerd namespace.
7. **The double miss.** A is removed by kubelet GC, then B is pulled, and nothing is saved. That's no regression, but say it plainly.
8. **His own images.** Run the private, ghcr, nvcr and quay pairs locally with the tool.

## Suggested order

1. Measurement harness on a real node: time to ready, RSS, disk.
2. Upstream-able memory fixes: #2119, and freeing windows of resident spans.
3. Phase 1: node store keyed by payload digest, the chunking above, zstd at rest, pin on mount and unpin on unmount, startup reconcile from `Walk`, daemon-wide caps, span-granular fetch.
4. Post the numbers and the lifecycle on #1869, then ask about the artifact.
5. Phase 2 only if the numbers call for it: block-granular fetch and headers carried in the index.
