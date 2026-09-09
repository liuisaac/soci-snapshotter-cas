# Content-addressed chunk cache (CAS) for SOCI

Status: **proposed, implemented behind a flag** (`[cas] enable = false`).
Companion to upstream discussion
[awslabs/soci-snapshotter#1869](https://github.com/awslabs/soci-snapshotter/discussions/1869).

Part I explains the theory and the measurements that fix the design. Part II
describes what is implemented in this tree, file by file, and how to run it.

---

# Part I: Theory and findings

## 1. The problem and the constraints

SOCI lazily loads a layer by fetching *spans*: regions of the compressed blob
delimited by gzip checkpoints, cached per layer on disk, deleted when the layer
is unmounted. Two images that share most of their bytes but not their layer
digests share nothing at the node: every mount of a rebuilt image refetches and
re-inflates the same content.

The upstream proposal (#1869) was a global span cache keyed by span digest.
The maintainer response set the constraints, quoted verbatim because the design
is shaped by them:

> "However there remains the question of the lifecycle of such a cache, and how
> to make sure we don't hold onto such content forever. ... A garbage collector
> would be a solution, however it seems like a poor experience to keep things in
> the cache for x amount of time instead of having a clearer notion of when it's
> finished being pulled. ... For container tasks, memory is generally a very
> high priority. CPU/disk throttling will simply make the task run slower, but
> using too much memory will OOM-kill a task. ... If we can find a clear boundary
> for when we can get rid of cached items I would be a lot more on board."

| # | Requirement | Answer in this design |
|---|---|---|
| R1 | A clear, non-temporal boundary for "this can go" | Pinned while any mounted layer references the chunk; eligible the moment the last one unmounts. Same rule as today's span cache directory. |
| R2 | No "keep for x minutes" | No TTL, no timer, no collector goroutine. Eviction is triggered only by a byte cap (or an operator prune). |
| R3 | Zero RAM regression | Content on disk only; index mmap'd; metadata in bbolt. Heap delta per layer ≈ 0 (section 6). |
| R4 | Ops can predict eviction | Two numbers (`max_bytes`, `low_watermark_bytes`), a deterministic order, and a `Victims()` view of what goes next. |
| R5 | Additive, no zTOC coupling | New sibling artifact in the SOCI index. zTOC digests unchanged. Old snapshotters ignore the blob. |
| R6 | Warm starts faster, fewer registry bytes, no cold regression | Section 6 budget; tests in Part II assert zero registry reads on warm and rebuilt layers. |
| R7 | Disk may grow a little | The retained tier is the only new disk, bounded by `max_bytes`. |

## 2. Why spans cannot be the cache key

A span is cut at the first deflate block boundary after 4 MiB of *uncompressed*
output (`ztoc/compression/gzip_zinfo.c:280-281`) and its digest is SHA-256 of
the **compressed** bytes (`ztoc/zinfo_builder.go:101-123`, verified in
`fs/span-manager/span_manager.go`). Two spans match only when the compressed
bit streams are identical from their start offsets. Any earlier change shifts
the deflate stream and every later checkpoint, so reuse is limited to an
unchanged prefix of a byte-identical build.

### 2.1 Measurement on real image pairs

Method (tools in `experiment/`, Appendix A): pull both images of a pair from
Docker Hub, reproduce SOCI's checkpoint loop in C, compute per-span compressed
digests exactly as `getPerSpanDigests` does, and count bytes of the newer
image whose identity exists anywhere in the older image. Compare with
content-defined chunking (normalized FastCDC, Gear hash, SHA-256 identity) over
the uncompressed tar under several policies.

| Pair (older → newer) | Layers differing | Payload | Span digest | File-scoped CDC | Packed CDC, forced cut at span edges |
|---|---|---:|---:|---:|---:|
| python 3.12.10 → 3.12.11 slim | 4 / 4 | 124 MB | **0.00 %** | 61.8 % | 42.8 % |
| nginx 1.29.0 → 1.29.1 | 7 / 7 | 192 MB | **0.00 %** | 73.8 % | 50.1 % |
| node 22.19.0 → 22.20.0 slim | 5 / 5 | 226 MB | 18.3 % | 57.3 % | 45.1 % |
| redis 8.0.2 → 8.0.3 | 6 / 7 | 128 MB | **0.00 %** | 49.3 % | 33.0 % |
| traefik v3.4.0 → v3.4.1 | 3 / 4 | 216 MB | **0.00 %** | 13.9 % | 10.9 % |
| postgres 17.5 → 17.6 | 14 / 14 | 453 MB | 6.4 % | 85.3 % | 54.2 % |

Findings:

1. **Span digests give effectively nothing across a patch bump.** 0 % in four
   of six pairs, 18 % at best. The intuition that a global cache "wouldn't be a
   bad optimization" is right; the unit is wrong.
2. **Identity must be computed over file payloads, not the tar stream.**
   Chunking the raw tar (headers included) drops python from 62 % to 19 %
   because mtimes in headers change on rebuild even when payloads do not.
3. **Chunk boundaries must not be forced at span boundaries.** Doing so loses
   up to 28 points (postgres) because spans are only 4 MiB uncompressed and a
   forced cut disturbs one chunk in every few. Chunks straddle spans; section 5
   makes that free.
4. **CDC only pays inside large files.** Fixed 1 MiB pieces within a file
   (Nydus-style) equal file-scoped CDC on most images but collapse on rebuilt
   binaries (traefik 0.5 % vs 13.9 %, node 43 % vs 57 %).

### 2.2 Cross-family sharing

Chunk sets of the newer image of each pair, compared with the union of the
other five images:

| Image | Payload | Bytes also present in some other image |
|---|---:|---:|
| python 3.12.11 slim | 124 MB | 68.6 % |
| redis 8.0.3 | 128 MB | 63.0 % |
| nginx 1.29.1 | 192 MB | 45.3 % |
| node 22.20.0 slim | 226 MB | 33.5 % |
| postgres 17.6 | 453 MB | 0.6 % |
| traefik v3.4.1 (alpine) | 224 MB | 0.0 % |

Unrelated images on the same Debian snapshot share a third to two thirds of
their bytes through layers whose digests differ. That reuse is invisible to
containerd and to any per-image cache; it needs a node-global, content-keyed
store.

## 3. Chunking policy

| Parameter | Value | Why |
|---|---|---|
| Payload domain | Regular-file payload bytes only. | Identity independent of mtime, uid, path: a rebuilt layer with unchanged file contents reuses every payload chunk. |
| Meta domain | Everything else (tar headers, padding, PAX records, trailer), packed in order into CDC chunks (min 16 KiB / target 64 KiB / max 256 KiB), each bounded to a 4 MiB tar extent. | `fs/reader` verifies file attributes on first open by reading the tar header through the span manager, so the index must cover headers or a released span would have to be refetched. Kept separate so header changes never disturb payload identity. Headers are 2-4 % of bytes (python: 3.0 MB of 97 MB) and reuse poorly across rebuilds, which is the measured cost of correctness here. |
| Files ≥ 16 KiB | One chunk if ≤ 1 MiB, else normalized FastCDC min 128 KiB / target 512 KiB / max 2 MiB, restarted at each file | 512 KiB is the knee between object count and reuse; CDC only helps inside large files. |
| Files < 16 KiB | Packed in tar order into CDC chunks, min 16 KiB / target 64 KiB / max 256 KiB | Per-file objects for tiny files cost an inode plus block rounding each. Packing at 64 KiB keeps reuse within one point of per-file (61.8 vs 62.6 on python) with 3x fewer objects. |
| Boundaries at span edges | Never forced | Finding 3. |
| Identity | SHA-256 of chunk bytes | Same primitive as the rest of the image stack. |

Reuse is deterministic: a file whose payload bytes are unchanged produces the
same chunks regardless of tar offset, compression, neighbours or metadata. For
packed tiny files the guarantee weakens to "the run of neighbouring tiny files
is unchanged", which is the measured one-point cost. The index covers every
byte of the uncompressed archive, so any read the snapshotter makes (payload
or header) resolves to chunks.

## 4. Cache lifecycle and eviction

### 4.1 Two tiers, one rule each

| Tier | Membership | Bound | Deletion trigger |
|---|---|---|---|
| **Pinned** | Referenced by at least one attached (mounted) layer's chunk index | Sum of unique chunk bytes of mounted layers, ≤ today's span-cache disk | Never while pinned. Becomes retained on the last detach, the same event that deletes the span cache directory today. |
| **Retained** | Everything else on disk | `max_bytes` | Synchronously inside `Publish` when the cap is exceeded, down to `low_watermark_bytes`; or `Prune()`. |

`max_bytes = 0` is legal and is the shipped default: chunks are deleted the
moment they are unpinned. That is *exactly* today's lifecycle plus
deduplication across concurrently mounted layers (33-69 % on section 2.2's
images). Retention (`max_bytes > 0`) is the second step and buys warm starts
of related images.

Ops already know both halves: pinned = containerd lease/GC-root semantics;
retained = kubelet image GC (high/low thresholds, oldest first, no age timer
needed).

### 4.2 Eviction order

Each object persists `hits` (number of layer attaches that referenced it,
ever) and `released` (time of last unpin). Order: **probation (`hits == 1`)
before protected (`hits ≥ 2`); within a tier, oldest release first.**

This is a segmented LRU whose access event is a *layer attach*, not a read:

* reads reach the store about once per mount and are otherwise absorbed by
  the page cache, so a read-driven LRU degenerates to FIFO with jitter;
* a mount that references a chunk is exact evidence that a second image wanted
  it, which is the quantity the cache exists to exploit;
* it is scan-resistant (a one-off large image enters probation and goes
  first), restart-safe (both fields are in bbolt), and explainable
  (`Victims()` lists what goes next and why).

### 4.3 Why not W-TinyLFU

W-TinyLFU (window LRU, SLRU main, count-min-sketch admission) is the best
general policy for skewed *read* streams over key spaces too large to count
exactly. None of its preconditions hold here:

1. **The popularity signal is exact and free.** Each attached layer's chunk
   index lists precisely which chunks it references; `hits` is the true
   cross-image frequency, known at admission time before any read. A sketch
   approximates a number we already have.
2. **Admission control conflicts with pinning.** TinyLFU's core move is to
   refuse a newcomer whose estimated frequency is below the victim's. While a
   layer is mounted its chunks must be admitted; the only admission decision
   is at unpin ("retain or drop"), and probation/protected already encodes it.
3. **Read frequency is the wrong frequency.** The sketch would be counting
   mounts badly instead of exactly.
4. **Sketch state does not survive restarts**; `hits` does.
5. **Explainability.** "Probation, oldest release" is a sentence an operator
   can act on. "Sketch estimate 2 < 3" is not.
6. **Its hit-ratio edge comes from filtering one-hit wonders in Zipfian read
   traces.** Every publish here comes from a mounted layer, so there are none
   to filter.

RAM is not the discriminator: 20 GiB of 512 KiB chunks is ~40 K objects, a few
MB of metadata under any policy. The same reasoning rejects S3-FIFO and ARC.

### 4.4 Where "garbage collection" work actually happens

* **Detach** (span manager close): unpin; with `max_bytes = 0`, delete.
* **Publish**: if over the cap, evict to the low watermark before writing.
* **Store open**: delete publish scratch, reset pins (they are process state),
  reconcile records against files, enforce the cap on whatever a previous
  configuration retained.

## 5. Read path and the straddling-chunk rule

With an index attached, `GetContents(start, end)` looks up the segments
covering the range, `open`s each chunk (open, not stat, so eviction cannot
race), serves hits with `pread`, and hands the remaining sub-ranges to the
stock span path unchanged. After a miss, every span touched is scheduled for
publication: its bytes are read back from the per-layer span cache (page-cache
hot), cut into chunks by the index, and queued.

A chunk that straddles a span boundary is completed **only from spans that are
already local**: the one just inflated, a neighbour's cached copy, or a
neighbour's resident chunks. Completing it costs at most one extra inflate of an
already-fetched span and never a registry fetch. Consequences:

* cold reads fetch exactly the spans they fetch today; no network regression;
* the background fetcher walks spans sequentially, so straddlers complete as it
  goes and a fully background-fetched layer ends up 100 % chunked;
* until then, straddler bytes are served as today from the span cache.

Once every chunk overlapping a span is resident, the per-layer copy of that
span is deleted and the span enters a new `chunked` state. Reads of a
`chunked` span come from chunk files; a missing chunk (corruption, or an
operator deleting files by hand) demotes the span to `unrequested` and it is
fetched again like a cold one. The background fetcher and prefetch skip spans
whose chunks are all resident.

## 6. Budgets

RAM:

| Item | Today | With CAS |
|---|---|---|
| Content in Go heap | 0 (span cache is `Direct`, disk only) | 0 (chunks are files; reads are `pread`) |
| Per-layer index | zTOC span digests + cgo zinfo (32 KiB window per span) | unchanged + mmap'd chunk index (page cache, not heap; 109-205 KB for python's layers) |
| Transient on miss | one inflated span per in-flight span goroutine | same; publication adds at most 2 in-flight spans per layer plus ≤ 2 neighbours each |
| Store metadata | – | bbolt (mmap) |
| Publish | – | bounded queue (`publish_queue_bytes`), drop on full |

Network and disk:

| Scenario | Registry bytes | Disk |
|---|---|---|
| Cold start, nothing related seen | identical to today | ≤ today per layer (span copies released once chunked) |
| Warm start after a patch bump | today × (1 − reuse); reuse 49-85 % on Debian-based images | +0 |
| Unrelated image on the same distro snapshot | today × (1 − 33..69 %) | shared chunks stored once |
| Background fetch | skips spans whose chunks are resident | – |
| Retained tier | – | ≤ `max_bytes`, the only new disk |

---

# Part II: Implementation

## 7. Code map

| Path | What it is |
|---|---|
| `cas/chunker.go` | Normalized FastCDC (`ChunkerParams.Cut`), deterministic Gear table. Changing the table is a format change. |
| `cas/builder.go` | `BuildFromTar`: one pass over an uncompressed tar, offsets computed exactly like the zTOC builder, three chunking domains (packed small files, file-scoped large files, meta bytes via a tee on the tar stream), whole-file objects. |
| `cas/index.go` | Chunk index format v1 (fixed-width, checksummed, mmap-able), `Marshal`/`Parse`/`OpenFile`, `Lookup`/`Range`/`Run` for the read path. |
| `cas/store.go` | The two-tier store: objects dir + `meta.db` (bbolt). `Pin`/`Unpin`/`Publish`/`Prune`/`Delete`/`Stats`/`Victims`. Reconcile at open. |
| `cas/publisher.go` | Bounded async publish queue with duplicate coalescing. |
| `cas/cas_test.go` | Unit tests: chunker bounds/determinism/resync, builder coverage and reconstruction, index corruption, store lifecycle, eviction order, reopen reconcile, publisher backpressure. |
| `cache/cache.go` | `BlobCache.Remove(key)` added (directory and memory caches) so a span's per-layer copy can be released. |
| `fs/span-manager/span.go` | New `chunked` state and its transitions. |
| `fs/span-manager/cas.go` | `AttachCAS`, `getContentsCAS`, `readChunkedSpan`, `publishSpan`, `releaseSpan`, background-fetch skip. |
| `fs/span-manager/span_manager.go` | `GetContents` dispatch, `chunked` handling in `getSpanContent`, hooks in `FetchSingleSpan`/`ResolveSpan`, unpin in `Close`. |
| `fs/span-manager/cas_test.go` | Cold→warm reads, cross-layer reuse with a rebuilt layer, background-fetch skip, missing-chunk recovery, wrong-layer rejection. Registry reads are counted; warm and rebuilt reads assert zero. |
| `fs/layer/layer.go` | Resolver opens the store and publisher when `[cas] enable = true`; `attachChunkIndex` fetches, validates (layer and zTOC digest, inside the blob and on the descriptor), mmaps and attaches. |
| `fs/fs.go` | `findChunkIndexArtifact` by media type, threaded into `Resolve`. |
| `soci/chunk_index.go` | Build side: media type, annotations, `WithChunkIndex`, build/reuse/push, artifacts-DB entry. |
| `soci/soci_index.go`, `soci/artifacts.go` | Chunk index descriptors merged into the index manifest; `soci_chunk_index` artifact type. |
| `cmd/soci/commands/{create,convert}.go` | `--chunk-index` flag. |
| `config/fs.go`, `config/defaults.go`, `config/config.toml`, `docs/config.md` | `[cas]` section. |
| `fs/metrics/common/metrics.go` | `cas_*` metric names. |
| `experiment/` | The measurement tools and raw results behind Part I. |

## 8. Artifact format

Media type `application/vnd.amazon.soci.chunk-index.v1+bin`, a sibling of the
zTOC in the SOCI index manifest, discovered by media type exactly like the
prefetch artifact (`fs/fs.go`). Descriptor annotations:
`com.amazon.soci.image-layer-digest`, `com.amazon.soci.ztoc-digest`,
`com.amazon.soci.chunk-profile`.

```
header   160 B   magic "SOCICHNK", version, counts, table offsets,
                 payload bytes, layer SHA-256, zTOC SHA-256, profile string offset
chunks   48 B×N  {digest[32], size u32, flags u32, first_seg u32, pad}  first-seen order
segments 24 B×M  {uoff u64, len u32, chunk u32, coff u32, pad}  sorted by uoff
profile          ASCII, e.g. fastcdc/131072/524288/2097152;whole<=1048576;pack<16384@16384/65536/262144
trailer  32 B    SHA-256 of everything above
```

A segment says: uncompressed tar bytes `[uoff, uoff+len)` are chunk `chunk`
at `[coff, coff+len)`. Segments never cross a file boundary, so a packed chunk
has one segment per small file, a CDC'd large file one per chunk, and a meta
chunk one per header/padding run, interleaved with payload segments in the
table. `first_seg` plus the rule that one occurrence's segments appear in
increasing `coff` order lets `ChunkSegments` reassemble any chunk by a short
forward walk. `Parse` verifies the checksum, ordering, non-overlap, chunk
references and `first_seg` before any lookup. The layer and zTOC digests live both inside the blob and on the
descriptor; a mismatch on either rejects the attachment and the layer runs on
the span path.

Fixed-width was chosen over FlatBuffers to avoid a codegen dependency for a
format whose two tables are plain arrays; switching is mechanical if
maintainers prefer consistency with `ztoc/fbs`.

Real sizes (python:3.12.11-slim, arm64, `soci convert --standalone
--chunk-index`): 108 602 B (656 chunks: 397 whole-file, 220 packed, 21 CDC, 18
meta) and 204 554 B (969 chunks: 772 / 123 / 32 / 42) for layers whose zTOCs
are 715 KB and 1.5 MB, i.e. 13-15 % of the zTOC, mmap'd rather than heap.

## 9. Build side

`soci create --chunk-index` (and `soci convert --chunk-index`) builds one
chunk index per zTOC. The builder decompresses the layer once more and streams
it through `cas.BuildFromTar`; SHA-256 and Gear run at memory speed, so the
pass is inflate-bound. On the python image the whole convert including two
chunk indexes took 0.9 s wall.

When a zTOC is reused from the artifacts DB, the chunk index bound to *that*
zTOC is reused too (`getExistingChunkIndex` re-reads the blob header to check
the binding); otherwise the layer is copied out and chunked. Entries are
written as `soci_chunk_index` with the zTOC digest in `Location`. GC labels
follow the existing generic `ztoc.<i>` labelling of every index blob.

## 10. Runtime

### 10.1 Attach

`Resolver.Resolve` receives the chunk index descriptor found by
`findChunkIndexArtifact`. `attachChunkIndex` fetches the blob into a temp file
(unlinked immediately, the mapping keeps it), `cas.OpenFile`s it, checks the
digests, and calls `SpanManager.AttachCAS`, which pins every chunk digest for
the layer key in one bbolt transaction. Any failure logs a warning and the
layer proceeds without CAS.

### 10.2 Span state machine

```
unrequested ──▶ requested ──▶ fetched ──▶ uncompressed
     │                            │              │
     │ (all chunks resident)      └──────┬───────┘
     ▼                                   ▼ (all chunks resident, copy released)
  chunked ◀──────────────────────────────┘
     │ (chunk missing/corrupt)
     └──▶ unrequested
```

`chunked` is only reachable with an index attached. `getSpanContent` serves it
from chunk files and demotes on a miss. `FetchSingleSpan` (background) and
`ResolveSpan` (prefetch) go straight to `chunked` when the store already has
every chunk of the span, which is where warm-start registry savings come from
for background traffic.

### 10.3 Publication

`schedulePublish` marks each span of a missed range in-flight and runs
`publishSpan` under a per-layer semaphore of 2. `publishSpan` reads the span's
uncompressed bytes locally (`readLocalSpan`: from the uncompressed cache copy,
or by inflating the compressed copy under the span lock), walks the index's
segment runs overlapping the span, assembles every non-resident chunk from
local data (`bytesFor`, reaching at most two spans either side), and submits it.
It then releases the span if everything is resident, and gives the two
neighbours the same chance, since a straddler it just completed may have been
their last missing piece. Index lifetime is refcounted so `Close` never blocks
on, or unmaps under, a background publication.

### 10.4 Store internals

```
<root>/cas/objects/sha256/<aa>/<digest>   immutable chunk files
<root>/cas/tmp/                            publish scratch (emptied at open)
<root>/cas/meta.db                         bbolt
  objects: digest -> {size, refs, hits, present, released}
  victims: tier(1) | released(8, BE) | digest -> nil   (only refs == 0)
  layers : layer key -> pinned digests
```

Publish is verify-digest → cap check (evict retained if needed) → write tmp →
record → atomic rename. No fsync: a crash can lose a chunk, never expose a wrong
one. `Pin` records the layer's digest list so `Unpin` needs no index. Open
descriptors keep evicted bytes readable (POSIX unlink semantics).

## 11. Configuration, CLI, metrics

```toml
[cas]
  enable = false               # off: no code path changes
  max_bytes = 0                # 0: delete on last unpin (today's lifecycle + dedup)
  low_watermark_bytes = 0      # 0: 90 % of max_bytes
  publish_workers = 2
  publish_queue_bytes = 134217728
```

Build: `soci create --chunk-index`, `soci convert --chunk-index`.

Metrics (`soci_fs_*`, labelled by layer unless noted): `cas_bytes_hit`,
`cas_bytes_miss`, `cas_fallback_count`, `cas_chunk_publish_count`,
`cas_chunk_dropped_count`, `cas_chunk_deferred_count`,
`cas_chunk_corrupt_count`, `cas_span_released_count`,
`cas_background_fetch_skipped_count`, `cas_store_evicted_bytes` (daemon-wide).

## 12. Test evidence

All of the following pass under `go test -race` on Linux (arm64, Go 1.25):

* `cas`: 18 tests covering the chunker (bounds, determinism, ≥ 90 % reuse after
  a one-byte insertion), builder (every regular file reconstructible from
  chunks, offsets equal to independently computed tar offsets, intra-layer
  dedup, gaps reported), index (corruption and truncation rejected, mmap open),
  store (verify/dedup, `max_bytes = 0` deletes on last unpin, eviction order
  probation-then-protected oldest-first, full-of-pinned refusal, reopen
  reconciles orphans and stale records and resets pins, zero cap drops retained
  content on open, delete and prune), publisher (coalescing, drops under a
  100-byte queue).
* `fs/span-manager`: cold read (payloads and, as `fs/reader` does on first
  open, tar headers) fetches spans, every chunk is published, every per-layer
  span copy is released, warm reads make **zero** registry reads,
  prefetch and background fetch of chunked spans make zero registry reads,
  unmount with `max_bytes = 0` empties the store; a rebuilt layer (new first
  file shifting every offset, one tiny file changed) reads its unchanged files
  with **zero** registry reads and only fetches the changed one; a layer
  re-attached to a warm store background-fetches with zero registry reads; a
  chunk deleted behind the store's back triggers a refetch and is republished;
  an index for another layer is rejected. All pre-existing span manager tests
  unchanged and passing.
* `soci`: `buildSociLayer` with `WithChunkIndex` emits a bound, parseable
  index and reuses it on the next build; nothing is emitted without the option.
* `soci convert --standalone --chunk-index` on python:3.12.11-slim (arm64)
  produces a v2 SOCI index with two zTOCs and two chunk indexes (656 and 969
  chunks), verified by parsing the blobs; the whole convert took 0.9 s wall.

## 13. Known gaps and follow-ups

* **Daemon shutdown** does not call `Resolver.Close`; the publisher queue is
  dropped at exit and the store reconciles at next open. Harmless, but a
  `Close` on the `FileSystem` interface would let queued chunks land.
* **No `soci cas status/prune` CLI yet.** bbolt holds an exclusive lock while
  the daemon runs, so the CLI needs an RPC or a metrics-based view. `Stats()`
  and `Victims()` exist on the store for that purpose.
* **Pinning cost** is one bbolt transaction of N puts per attach (N = chunks in
  the layer; 927 for python's largest layer). Measured negligible in tests;
  worth a metric before default-on.
* **Namespacing.** The store is node-global like containerd's content store; a
  tenant can only read bytes whose SHA-256 it presents in a trusted index. If a
  stricter boundary is wanted, key the object path by a trust-domain prefix.
* **Rollout gate** before flipping the default: `max_bytes = 0` in canary
  (prove RAM flat and cold-start registry bytes identical), then `max_bytes >
  0` measuring warm-start p50/p99 and registry bytes on the fleet's own image
  families (Part I numbers are public images; traefik shows the floor).

---

## Appendix A: reproducing the measurements

Tools in `experiment/`: `spans.c` (SOCI checkpoint loop), `cdc.c` (normalized
FastCDC + SHA-256), `exp.py` (pull, compare policies), `cross.py` (cross-family
sharing), `results.txt` (raw output for every pair). Needs a C compiler with
zlib (and OpenSSL on Linux), and Python 3.

```
cc -O2 -o spans spans.c -lz
cc -O2 -o cdc cdc.c -lcrypto     # macOS: builds against CommonCrypto without -lcrypto
python3 exp.py library/python:3.12.10-slim-bookworm,library/python:3.12.11-slim-bookworm
python3 cross.py library/python:3.12.11-slim-bookworm library/nginx:1.29.1 ...
```

Full policy table for python 3.12.10 → 3.12.11 slim (124 MB payload, 5018 files):

| Policy | Objects | Reuse |
|---|---:|---:|
| SOCI span digest, 4 MiB | 33 | 0.00 % |
| File-scoped, tiny (<4 KiB) files left as gaps | 2020 | 60.2 % |
| File-scoped, every file an object | 5070 | 62.6 % |
| Packed payload stream, 512 KiB target | 338 | 47.7 % |
| Packed + forced cuts at span boundaries | 360 | 42.8 % |
| Hybrid: files ≥ 128 KiB scoped, smaller packed @ 64 KiB | 901 | 59.0 % |
| **Hybrid: files ≥ 16 KiB scoped, smaller packed @ 64 KiB (implemented)** | **1587** | **61.8 %** |
| Raw tar stream CDC, headers included | 214 | 19.3 % |
| Fixed 1 MiB within file (Nydus-like) | 5045 | 62.6 % |
