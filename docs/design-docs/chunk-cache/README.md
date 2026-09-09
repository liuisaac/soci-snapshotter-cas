# Content-addressed chunk cache (CAS) for SOCI

Status: **proposed, implemented behind a flag** (`[cas] enable = false`).
Companion to upstream discussion
[awslabs/soci-snapshotter#1869](https://github.com/awslabs/soci-snapshotter/discussions/1869).
[`CRITIQUE.md`](CRITIQUE.md) is an adversarial review of the first version of
this branch; Part 0 answers it point by point and the rest of the document is
the design as it stands after those answers.

- Part 0: what the critique found, what changed, what remains a policy call.
- Part I: theory and measurements that fix the design.
- Part II: what is implemented, file by file, and how to run it.

---

# Part 0: Response to the critique

The critique's central finding was correct and decisive: the first version
measured *chunk-level* reuse (49–85 %) but could only *realise* span-level
reuse, because the registry serves gzip and a chunk is defined on inflated
bytes, so any changed byte in a 4 MiB span forced the whole span to be
fetched. With tar headers changing on every rebuild (mtimes), the realisable
number was 0–47 %, median about 15 %. That is a structural property of the
first design, not an implementation bug, and it is what this revision fixes.

## S1 + S2: the fetch unit is now a deflate block, and headers never touch the network

Two changes, both in the artifact and the read path:

1. **Block-granular fetch.** The chunk index now carries every deflate block
   boundary of the layer (`in`, `out`, `bits`), which is a zTOC checkpoint
   without its 32 KiB window. At runtime the window is rebuilt from bytes the
   node already has (resident chunks, index meta, or the previous block just
   inflated) and the block is raw-inflated with `inflatePrime` +
   `inflateSetDictionary`, exactly as `gzip_zinfo.c` resumes at a checkpoint.
   A missing chunk therefore costs the registry the blocks it overlaps
   (median 17–21 KiB compressed on the six images), not the span. If the
   window cannot be assembled locally, the code falls back to the span's zTOC
   checkpoint, which stores its own window; the result is still correct, only
   the fetch is larger.
2. **Headers live in the artifact.** Every non-payload byte of the tar
   (headers, padding, PAX records, trailer) is carried in the chunk index,
   gzip-compressed there (10x) and mmap'd raw at runtime. `fs/reader`'s
   first-open verification reads its header from the index; nothing about
   mtimes is fetched or cached. The artifact grows to 1.2 % of the compressed
   layer (python: 159 KB and 338 KB against 13.6 MB and 28.1 MB layers).

Re-measured with the critique's own method on the same six pairs
(`experiment/blockskip.py`, `results.txt`):

| Pair (older → newer) | Critique: spans skippable incl. headers | **Now: registry bytes on a warm start, as % of today** | Range requests (today: spans) | Files openable with zero network |
|---|---:|---:|---:|---:|
| python 3.12.10 → 3.12.11 slim | 0.0 % | **44 %** | 84 (33) | 71 % of files, 62 % of bytes |
| nginx 1.29.0 → 1.29.1 | 27 % | **30 %** | 75 (52) | 65 %, 74 % |
| node 22.19.0 → 22.20.0 slim | 26 % | **42 %** | 12 (58) | 93 %, 43 % |
| redis 8.0.2 → 8.0.3 | 3 % | **55 %** | 64 (36) | 62 %, 49 % |
| traefik v3.4.0 → v3.4.1 | 4 % | **93 %** | 10 (53) | 99.8 %, 0.5 % |
| postgres 17.5 → 17.6 | 43 % | **19 %** | 56 (119) | 75 %, 85 % |

The realised saving now tracks the chunk-level number instead of collapsing
to the span-level one: a median of 57 % of registry bytes avoided on a warm
start across the Debian-based pairs, with a request count comparable to
today's (coalescing gaps under 128 KiB brings python to 42 requests for a
3-point cost). traefik is the floor: a single rebuilt Go binary shares
nothing, and no chunking helps that.

## S3: retention is bound to containerd's own lifecycle, and the default is today's

The critique is right that cross-image reuse is by definition reuse of bytes
no mounted layer references, and that a size-capped cache "re-frames" the
maintainer's objection rather than dissolving it. The revision offers a
boundary that is not size and not time:

- `retention = "mount"` (**default**): a chunk is deleted the moment no
  mounted layer references it. Byte-for-byte the lifecycle of today's span
  cache directory. Its benefit is deduplication among layers mounted at the
  same time, which includes the common rolling-update case where the old
  pod's layers are still mounted while the new version starts.
- `retention = "snapshot"`: a chunk is kept while any *snapshot on the node*
  references a layer whose index references it, and deleted when containerd
  removes the last such snapshot. The snapshotter learns this from the
  existing `Remove` call (new `FileSystem.ReleaseLayer` hook). That is the
  boundary containerd itself uses for image content and that kubelet image
  GC drives; an operator who already reasons about "images on the node"
  needs no new concept. `max_bytes` remains as a hard ceiling on the
  retained tier only.

Whether maintainers accept the second mode is still their call. What the
branch now gives them is a boundary phrased in their own lifecycle, an
opt-in, and a default that changes nothing.

## S4: on a warm node, first opens of unchanged files need no network

With headers in the index and payload chunks resident, `Verify` and the
payload read both complete locally: 62–99.8 % of files per the table above.
Changed files cost a block-sized fetch, smaller than today's span. So the
feature does move start latency on rebuilt images, not only background
bytes. The test `TestCASRebuiltLayer` asserts zero registry reads for
unchanged files of a rebuilt layer with every mtime changed, headers included.

## S5: adoption cost stands

Every image must be (re)indexed with `--chunk-index`. The artifact is 1.2 % of
the layer and the build pass is inflate-bound (python: 1.1 s wall for the
whole convert). This is the same cost the prefetch artifact and zTOC changes
carry; nothing in the branch removes it.

## S6: stores are namespaced

`namespace_scoped = true` keeps one store per containerd namespace, so a
tenant can neither share nor probe chunks of another. The earlier framing
("node-global like containerd's content store") is withdrawn from this
document.

## Implementation flaws

| # | Finding | Status |
|---|---|---|
| I1 | Header verification defeated the read path | Fixed: headers in the artifact; verified by tests reading headers on warm layers |
| I2 | Background-fetched spans never published | Fixed: the background fetcher and prefetch fetch a span's missing chunks at block granularity and publish them; `TestCASBackgroundFetchPublishesAndSkips` |
| I3 | Tests modelled an impossible rebuild | Fixed: `TestCASRebuiltLayer` changes every mtime, shifts every offset, changes one file |
| I4 | Memory bound too loose | `publish_queue_bytes` default 32 MiB; inflate buffers bounded to 4 MiB each and 8 daemon-wide; chunks are sliced, not copied, from the inflate buffer; per-layer reuse cache is one 256 KiB tail; the per-layer span cache is not written on the chunk path |
| I5 | Cap semantics disagreed | `max_bytes` caps the retained tier only; pinned publishes are never refused; `cas_store_full_count` exported |
| I6 | `hits` over-counted | Layer key is the layer digest; a known layer re-attaching does not count; `TestStoreSnapshotRetentionAndEvictionOrder` |
| I7 | `FetchSingleSpan` raced the state machine | Fixed: the chunk path runs under `s.mu` |
| I8 | `SpanManager.cas` read without synchronisation | Fixed: `atomic.Pointer` |
| I9 | Read-path syscall amplification | Store keeps a bounded descriptor cache (`max_open_files`); `Has` consults it before `stat` |
| I10 | Cold-path write amplification | Gone: misses are inflated once, verified, served from the buffer and written once as chunks; no span-cache write, no read-back |
| I11 | Smaller items | `Resolver.Close` still not called at daemon exit (harmless); no CLI; fixed-width format retained (a FlatBuffers swap is mechanical) |

Bugs found while doing the above and worth recording: bbolt cursors skip
entries when the bucket is modified during iteration (eviction and
reconcile now select first, then delete), and a cached descriptor keeps an
unlinked chunk readable, so "delete a file behind the store's back" is not a
corruption test (the store's `Delete` is).

---

# Part I: Theory and findings

## 1. The problem and the constraints

SOCI lazily loads a layer by fetching *spans*: regions of the compressed blob
delimited by gzip checkpoints, cached per layer on disk, deleted when the
layer is unmounted. Two images that share most of their bytes but not their
layer digests share nothing at the node.

The maintainer response on #1869, quoted because the design is shaped by it:

> "However there remains the question of the lifecycle of such a cache, and how
> to make sure we don't hold onto such content forever. ... A garbage collector
> would be a solution, however it seems like a poor experience to keep things in
> the cache for x amount of time instead of having a clearer notion of when it's
> finished being pulled. ... For container tasks, memory is generally a very
> high priority. ... If we can find a clear boundary for when we can get rid of
> cached items I would be a lot more on board."

| # | Requirement | Answer |
|---|---|---|
| R1 | A clear, non-temporal boundary | Mount (default) or containerd snapshot removal. Never time. |
| R2 | No "keep for x minutes" | No TTL, no timer, no collector goroutine. |
| R3 | Zero RAM regression | Content on disk; index mmap'd; metadata in bbolt; bounded transient buffers (section 6). |
| R4 | Ops can predict eviction | Two numbers, deterministic order, `Victims()` view. |
| R5 | Additive, no zTOC coupling | Sibling artifact; zTOC digests unchanged; old snapshotters ignore it. |
| R6 | Warm starts faster, fewer registry bytes, no cold regression | Part 0 table; tests assert zero registry reads for unchanged files. |
| R7 | Disk may grow a little | Retained tier only, bounded by `max_bytes`; pinned tier ≤ today. |

## 2. Why spans cannot be the cache key

A span is cut at the first deflate block boundary after 4 MiB of *uncompressed*
output (`ztoc/compression/gzip_zinfo.c:280-281`) and its digest is SHA-256 of
the **compressed** bytes. Two spans match only when the compressed bit streams
are identical from their start offsets; any earlier change shifts the deflate
stream and every later checkpoint.

| Pair (older → newer) | Payload | Span digest reuse | File-scoped chunk reuse | Packed CDC, forced cut at span edges |
|---|---:|---:|---:|---:|
| python 3.12.10 → 3.12.11 slim | 124 MB | **0.00 %** | 61.8 % | 42.8 % |
| nginx 1.29.0 → 1.29.1 | 192 MB | **0.00 %** | 73.8 % | 50.1 % |
| node 22.19.0 → 22.20.0 slim | 226 MB | 18.3 % | 57.3 % | 45.1 % |
| redis 8.0.2 → 8.0.3 | 128 MB | **0.00 %** | 49.3 % | 33.0 % |
| traefik v3.4.0 → v3.4.1 | 216 MB | **0.00 %** | 13.9 % | 10.9 % |
| postgres 17.5 → 17.6 | 453 MB | 6.4 % | 85.3 % | 54.2 % |

Findings: span digests give nothing across a patch bump; identity must be
computed over file payloads (raw-tar chunking drops python to 19 % because
mtimes change); chunk boundaries must not be forced at span edges (up to 28
points lost); CDC only pays inside large files (fixed 1 MiB pieces collapse
on rebuilt binaries: traefik 0.5 % vs 13.9 %).

## 3. Why the fetch unit had to change too

Chunk reuse is a statement about uncompressed bytes. The registry serves
compressed bytes, and a deflate stream can only be entered at a point whose
preceding 32 KiB is known. SOCI enters at zTOC checkpoints, every 4 MiB, each
carrying its window. That makes the span the smallest fetch, and with headers
(mtimes) changing every few KB in a rebuilt layer, nearly every span contains
a changed byte. Measured: 0 % of python's spans were skippable.

The fix is to enter the stream at every deflate block instead. A block
boundary needs the same two things a checkpoint needs, the bit position
(recorded at build time, 24 bytes per block) and the window (the previous
32 KiB of uncompressed bytes). On a warm node the window is *already local*:
it is either in resident chunks, or in header bytes the index carries, or in
the block just inflated. So a chunk can be fetched as exactly the blocks that
overlap it. The remaining cost per missing chunk is the block slop at each
end, a median 17–21 KiB compressed. Part 0's table is the result.

Two consequences are worth stating plainly. Registry request count rises
when reuse is high and scattered (python 84 vs 33) unless nearby ranges are
coalesced (42 with a 128 KiB gap threshold, at a 3-point byte cost), which is
a tunable. And verification changes form: a partial span cannot be checked
against the zTOC's span digest, so fetched bytes are verified against the
chunk digests of the (checksummed, layer- and zTOC-bound) index instead,
chunk by chunk, before any byte is served or published.

## 4. Cross-family sharing

| Image | Payload | Bytes also present in some other image of the set |
|---|---:|---:|
| python 3.12.11 slim | 124 MB | 68.6 % |
| redis 8.0.3 | 128 MB | 63.0 % |
| nginx 1.29.1 | 192 MB | 45.3 % |
| node 22.20.0 slim | 226 MB | 33.5 % |
| postgres 17.6 | 453 MB | 0.6 % |
| traefik v3.4.1 (alpine) | 224 MB | 0.0 % |

Unrelated images on the same Debian snapshot share a third to two thirds of
their bytes through layers whose digests differ. With `retention = "mount"`
that sharing applies whenever the images run on the node at the same time.

## 5. Chunking policy

| Parameter | Value | Why |
|---|---|---|
| Payload domain | Regular-file payload bytes only | Identity independent of mtime, uid, path. |
| Meta section | Every other byte (headers, padding, PAX, trailer), stored verbatim in the artifact | The FUSE reader verifies file attributes from the tar header on first open; headers change on nearly every rebuild; carrying them makes header reads free and keeps header changes out of payload identity. 2–4 % of the layer, gzip'd 10x in the artifact. |
| Files ≥ 16 KiB | One chunk if ≤ 1 MiB, else normalized FastCDC 128 KiB / 512 KiB / 2 MiB, restarted per file | Knee between object count and reuse. |
| Files < 16 KiB | Packed in tar order, FastCDC 16 / 64 / 256 KiB | Per-file objects for tiny files cost an inode each; packing keeps reuse within a point. |
| Block table | Every deflate block boundary (`in`, `out`, `bits`) | Section 3. Empty for uncompressed layers (byte-addressable) and multi-member gzip (span fallback). |
| Identity | SHA-256 of chunk bytes | Same primitive as the rest of the stack. |

## 6. Lifecycle and eviction

| Tier | Membership | Bound | Deletion |
|---|---|---|---|
| Pinned | Referenced by an attached (mounted) layer | What is mounted, as the span cache today | Never while pinned |
| Retained (`snapshot` only) | Referenced by a known but unmounted layer | `max_bytes`, evicting to `low_watermark_bytes` | Cap crossed, or the last referencing snapshot removed |

Eviction order: probation (referenced by exactly one distinct layer digest,
ever) before protected; within a tier oldest release first. The access event
is a layer attach, not a read: reads reach the store about once per mount
and are otherwise absorbed by the page cache, whereas a second layer wanting
the chunk is exactly the signal the cache exists to exploit. Both fields are
in bbolt, so the order survives restarts and `Victims()` can print it.

W-TinyLFU is not used: the popularity signal here (which layers reference a
chunk) is exact and known at admission time, its admission filter would
refuse chunks of a layer being mounted, its sketch would count mounts badly
instead of exactly, and it does not survive restarts. RAM is not the
discriminator either way.

RAM budget:

| Item | Today | With CAS |
|---|---|---|
| Content in Go heap | 0 | 0 |
| Per-layer index | zTOC + cgo zinfo (32 KiB window per span) | + mmap'd chunk index (159–338 KB for python's layers, page cache) |
| Transient per miss | one inflated span per span goroutine (unbounded across reads) | one inflate buffer ≤ 4 MiB, at most 8 daemon-wide; fetched chunks live in the publish queue (≤ 32 MiB) until written |
| Per-layer reuse cache | – | one 256 KiB tail |
| Store metadata | – | bbolt (mmap), 128 cached descriptors |

---

# Part II: Implementation

## 7. Code map

| Path | What it is |
|---|---|
| `ztoc/compression/gzip_blocks.{c,h,go}` | `GzipBlockBoundaries` (every deflate block boundary; refuses multi-member gzip) and `InflateWithDictionary` (raw inflate primed at a boundary with a caller-supplied window). cgo, next to `gzip_zinfo.c`. |
| `cas/chunker.go` | Normalized FastCDC, deterministic Gear table. |
| `cas/builder.go` | One pass over the uncompressed tar: payload domains for chunks, a tee on the stream for meta bytes, block table and sizes passed in. |
| `cas/index.go` | Format v2: chunks, segments (payload or meta), blocks, meta section, layer/zTOC digests, checksum. `Marshal` (artifact or runtime form), `Expand`, `OpenFile` (mmap), `Range`/`Lookup`/`ChunkSegments`/`BlockContaining`/`BlockRange`/`Meta`. |
| `cas/store.go` | Two-tier store with `mount`/`snapshot` retention, `Pin`/`Unpin`/`Forget`/`Publish`/`Prune`/`Delete`, exact per-layer `hits`, retained-only cap, reconcile at open, descriptor cache. |
| `cas/publisher.go` | Bounded async publish queue with coalescing. |
| `fs/span-manager/cas.go` | Read path (meta from index, hits from store, misses fetched per block with local windows, verified, published, served), in-flight dedup, background/prefetch chunk fetch. |
| `fs/span-manager/span.go`, `span_manager.go` | `chunked` state; hooks under `s.mu`; `atomic.Pointer` attachment. |
| `fs/layer/layer.go` | Per-namespace stores, artifact expansion and attach, `ReleaseLayer`. |
| `fs/fs.go`, `snapshot/snapshot.go` | Artifact discovery by media type; `FileSystem.ReleaseLayer` called from `Remove`. |
| `soci/chunk_index.go`, `soci/soci_index.go`, `soci/artifacts.go` | Build side: block scan, chunking, artifact push, reuse via artifacts DB. |
| `cmd/soci/commands/{create,convert}.go` | `--chunk-index`. |
| `config/`, `docs/config.md`, `fs/metrics/common/metrics.go` | `[cas]` section, `cas_*` metrics. |
| `experiment/` | Measurement tools and raw results for Part 0 and Part I. |

## 8. Artifact format v2

Media type `application/vnd.amazon.soci.chunk-index.v1+bin`, a sibling of the
zTOC in the SOCI index manifest, discovered by media type like the prefetch
artifact. Annotations: `com.amazon.soci.image-layer-digest`,
`com.amazon.soci.ztoc-digest`, `com.amazon.soci.chunk-profile`.

```
header   192 B   magic "SOCICHNK", version 2, flags, counts, table offsets,
                 payload/meta/compressed/uncompressed sizes, layer + zTOC SHA-256
chunks   48 B×N  {digest[32], size, flags, first_seg}       first-seen order
segments 24 B×M  {uoff, len, chunk | META, coff}             sorted, gap-free over the whole archive
blocks   24 B×B  {in, out, bits}                             deflate block boundaries
meta             tar bytes outside payloads; gzip'd in the artifact (flag), raw at runtime
profile          ASCII chunking parameters
trailer  32 B    SHA-256 of everything above
```

`Expand` turns the artifact form into the runtime form (verifying the
artifact checksum, inflating the meta section, re-checksumming); `OpenFile`
mmaps the runtime form and validates ordering, coverage, references and
monotonic blocks before any lookup.

## 9. Runtime

Attach: fetch artifact → `Expand` → write to an unlinked temp file → mmap →
check layer and zTOC digests → `Pin` every chunk in the namespace's store.

Read (`getContentsCAS`): resolve the range to segments; meta segments come
from the index, resident chunks from the store's descriptor cache, chunks
fetched moments ago from the in-flight table; the rest are fetched:

1. tar ranges of the missing chunks → covering blocks → ranges, trimmed by
   the last inflated tail, coalesced across gaps under 128 KiB, split above
   4 MiB;
2. for each range, assemble the 32 KiB window from local bytes and
   raw-inflate from the block boundary; if the window is unavailable, fetch
   from the span's checkpoint and extract with its stored window;
3. assemble each chunk, verify SHA-256 against the index, publish, serve.

Any failure of steps 1–3 for a range serves that range through the stock span
path (`cas_fallback_count`). Background fetch and prefetch run the same fetch
for a span's missing chunks under `s.mu` and mark the span `chunked`; a
`chunked` span with a missing chunk is demoted and refetched.

Lifecycle: `SpanManager.Close` → `Unpin`; snapshot `Remove` →
`ReleaseLayer` → `Forget`; store open → reconcile (pins reset, orphans and
unknown chunks removed, cap enforced).

## 10. Configuration and metrics

```toml
[cas]
  enable = false
  retention = 'mount'          # or 'snapshot' (requires max_bytes)
  max_bytes = 0                # retained-tier cap
  low_watermark_bytes = 0      # 0: 90 % of max_bytes
  namespace_scoped = false
  publish_workers = 2
  publish_queue_bytes = 33554432
  max_open_files = 128
```

Metrics (`soci_fs_*`): `cas_bytes_hit`, `cas_bytes_miss`,
`cas_registry_bytes_fetched`, `cas_range_request_count`, `cas_fallback_count`,
`cas_window_fallback_count`, `cas_chunk_publish_count`,
`cas_chunk_dropped_count`, `cas_chunk_digest_mismatch_count`,
`cas_chunk_corrupt_count`, `cas_background_fetch_skipped_count`,
`cas_store_evicted_bytes`, `cas_store_full_count`.

## 11. Test evidence

All under `go test -race` on Linux/arm64, Go 1.25:

* `ztoc/compression`: every block of a 3 MiB gzip inflates in isolation from
  its 32 KiB window; two blocks in one call; a wrong window does not
  reproduce the block; multi-member files are refused.
* `cas`: chunker, builder (whole-archive coverage, header bytes in meta,
  every chunk reassembled from `ChunkSegments`), index (artifact/runtime
  forms, corruption, blocks), store (mount and snapshot retention, exact
  hits, eviction order probation-then-protected oldest-first, pinned never
  refused, forget deletes, reopen reconciles), publisher.
* `fs/span-manager`: cold-then-warm reads with zero registry bytes on warm
  (headers included) and no span-cache writes; background fetch alone
  populates the store, reads about the layer once, and skips the registry on
  re-attach; **a rebuilt layer with every mtime changed and every offset
  shifted opens its unchanged files with zero registry bytes, a changed
  small file costs less than a span, and background-fetching the whole
  rebuilt layer costs under a quarter of the layer**; window fallback yields
  correct bytes; a dropped chunk is refetched at block cost and republished;
  16 concurrent cold readers fetch about once; wrong-layer index rejected.
* `soci`: build emits a bound artifact with blocks and meta, reuses it.
* `soci convert --standalone --chunk-index` on python:3.12.11-slim: artifacts
  of 159 KB (638 chunks, 671 blocks) and 338 KB (927 chunks, 2572 blocks),
  1.1 s wall for the whole convert.

## 12. Known gaps

* Daemon shutdown does not close the resolver; queued publishes are dropped
  at exit and reconciled at next open.
* No `soci cas status/prune` CLI (bbolt holds an exclusive lock while the
  daemon runs); `Stats()` and `Victims()` exist for an RPC.
* Multi-member gzip layers get no block table and fall back to span fetches.
* End-to-end start-latency numbers on a real node remain to be taken; the
  unit tests establish the byte counts, not wall time.

## Appendix A: reproducing the measurements

```
cd experiment
cc -O2 -o spans spans.c -lz; cc -O2 -o blocks blocks.c -lz
cc -O2 -o cdc cdc.c -lcrypto     # macOS: builds against CommonCrypto without -lcrypto
python3 exp.py library/python:3.12.10-slim-bookworm,library/python:3.12.11-slim-bookworm
python3 spanskip.py  . library/python:3.12.10-slim-bookworm,library/python:3.12.11-slim-bookworm   # critique's span bound
python3 spanskip2.py . ...                                                                          # with headers
python3 blockskip.py . ...                                                                          # block-granular bound
python3 cross.py library/python:3.12.11-slim-bookworm library/nginx:1.29.1 ...
```

`results.txt` holds the raw output for all six pairs.
