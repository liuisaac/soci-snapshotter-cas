# Critique of the content-addressed chunk cache (branch `cas-chunk-cache`)

Reviewed against local `main` (77fb426) and upstream `awslabs/soci-snapshotter`
`main` (27a4f87, 9 trivial commits ahead, no conflicts with the branch).
All numbers below were measured on the six Docker Hub image pairs from the
design doc, using the cached layer blobs and the scripts in `experiment/`
(`spanskip.py`, `spanskip2.py`, `hdr.py`; run each as
`python3 <script> <experiment dir with exp.py and blobs/> old:tag,new:tag ...`). The branch builds and its `cas`,
`fs/span-manager`, `soci` and `config` tests pass with `-race` on linux/arm64.

The document is in three parts:

1. **Structural flaws.** Properties of the OCI layer format, of SOCI's fetch
   model, or of the maintainer's stated constraints. No amount of code on
   this branch changes them. Together they decide whether the idea is
   mergeable at all.
2. **Implementation flaws.** Things that are wrong or missing in the branch
   and can be fixed in the branch.
3. **Verdict** on what blocks merging regardless, and what the branch would
   have to demonstrate to change that.

---

## 1. Structural flaws (not fixable in this branch)

### S1. The wire unit is the span; the identity unit is the chunk. Network savings are bounded by the gap.

The registry serves gzip bytes. A chunk is defined on uncompressed bytes. To
produce any chunk the snapshotter must inflate from the nearest zTOC
checkpoint, i.e. from the start of the 4 MiB span. So a span can be skipped
on the network only if **every** chunk overlapping it is already resident.
A single changed byte anywhere in a span forces the whole span to be fetched,
no matter how much of the rest is reusable.

The design doc reports chunk-level byte reuse. The runtime can only realize
span-level reuse. Measured on the same pairs:

| Pair (older → newer) | Chunk reuse (design doc) | Spans with all *payload* chunks reusable | Compressed bytes skippable, payload only |
|---|---:|---:|---:|
| python 3.12.10 → 3.12.11 slim | 61.8 % | 2 / 33 = 6.1 % | 2.8 % |
| nginx 1.29.0 → 1.29.1 | 73.8 % | 20 / 52 = 38.5 % | 33.5 % |
| node 22.19.0 → 22.20.0 slim | 57.3 % | 30 / 58 = 51.7 % | 52.6 % |
| redis 8.0.2 → 8.0.3 | 49.3 % | 6 / 36 = 16.7 % | 10.1 % |
| traefik v3.4.0 → v3.4.1 | 13.9 % | 4 / 53 = 7.5 % | 1.8 % |
| postgres 17.5 → 17.6 | 85.3 % | 80 / 119 = 67.2 % | 66.1 % |

This is the upper bound for the background fetcher **even if headers reused
perfectly and verification were free**. It is a property of gzip + checkpoint
spacing, not of the chunker. Smaller spans (`soci create --span-size`) would
raise it at the cost of more range requests and a larger zTOC; that is a
different trade-off study, not a fix to this branch. A partial-span fetch
(span start to the compressed offset of the last non-resident chunk) is
possible and would soften the bound, but the prefix from the checkpoint to
the first changed byte is always paid.

### S2. Tar interleaves mtime-bearing headers with payloads, and real rebuilds change mtimes.

Across the six rebuilds, 50–80 % of tar headers differ from the previous
image, almost entirely by mtime:

| Image | Entries | Byte-identical header | Differs only by mtime |
|---|---:|---:|---:|
| python 3.12.11 slim | 6652 | 20 % | 5299 |
| nginx 1.29.1 | 5857 | 37 % | 3691 |
| redis 8.0.3 | 4335 | 29 % | 3061 |
| postgres 17.6 | 9916 | 51 % | 4801 |

A header sits every few KB in a small-file layer, so under S1 nearly every
span of such a layer contains a changed byte. Adding the header ("meta")
domain to the residency requirement, which the implementation does, gives
the number the runtime actually needs:

| Pair | Meta bytes | Meta chunk reuse | Spans fully reusable incl. meta | Compressed bytes skippable |
|---|---:|---:|---:|---:|
| python | 4.8 MB | 0.0 % | 0 / 33 = **0.0 %** | **0.0 %** |
| nginx | 4.2 MB | 2.6 % | 14 / 52 = 26.9 % | 28.5 % |
| node | 5.6 MB | 5.6 % | 15 / 58 = 25.9 % | 32.1 % |
| redis | 3.2 MB | 0.0 % | 1 / 36 = 2.8 % | 3.9 % |
| traefik | 0.7 MB | 0.2 % | 2 / 53 = 3.8 % | 1.0 % |
| postgres | 7.2 MB | 6.8 % | 51 / 119 = 42.9 % | 47.2 % |

The mtimes are set by the image producer's build. SOCI cannot normalize
them. Reproducible builds (`SOURCE_DATE_EPOCH`, `tar --mtime`) would fix S2
upstream of SOCI, but the images people actually run are not built that way,
and the design doc's headline numbers were taken from exactly those images.

### S3. The value requires the lifecycle the maintainer objected to.

The maintainer's comment on #1869 asks for "a clearer notion of when it's
finished being pulled" and is wary of "keep things in the cache for x
amount of time". The branch offers two modes:

* `max_bytes = 0`: content dies with the last mounted layer. This satisfies
  the objection exactly, and its benefit is confined to deduplication among
  layers mounted **at the same time**. That is a disk saving only (registry
  bytes are unchanged unless the second image's reads happen to arrive after
  the first image published the same chunks), and disk is the resource the
  maintainer said they do not mind spending.
* `max_bytes > 0`: content outlives its layers until a byte cap evicts it.
  This is the only mode with warm-start value, and it is a size-bounded
  cache with no natural end, which is the shape of thing the maintainer was
  lukewarm about. A byte cap is a better boundary than a TTL, but it does not
  dissolve the objection; it re-frames it.

Cross-image reuse is, by definition, reuse of bytes that no mounted layer
references. No implementation can deliver it without retention. Whether a
size-capped, pin-aware retained tier is acceptable is a policy decision for
the maintainers, not something the branch can settle.

### S4. The benefit is registry throughput, not the latency SOCI exists for.

SOCI's purpose is container start latency via lazy loading. On a warm node
the on-demand read path can only avoid a registry round-trip for a span that
is fully resident including its header chunk (S2). For every first open of
a file whose header changed, the latency is identical to today. So the p50
and p99 start-latency story, which is what would motivate a snapshotter
maintainer, is roughly unchanged on rebuilt images; the saving is background
bytes, and under S1 + S2 that saving is 0–47 % of the differing layers with
a median of about 15 %.

### S5. Adoption requires every image to be re-indexed with a new artifact.

The chunk index is built at `soci create` time by the publisher. Images
indexed before the flag, or by a pipeline that does not pass it, get
nothing. Mixed fleets see no benefit until the artifact is universal. This is
a cost, not a blocker, but it multiplies against S1–S4: the reward for the
fleet-wide re-index is the median 15 % above.

### S6. A node-global content-addressed store is a cross-tenant hash oracle.

Any tenant who controls a SOCI index can list a digest they do not own and
learn whether that content exists on the node by reading it. containerd
isolates content by namespace by default for this reason. Scoping the store
by namespace fixes the leak and also removes cross-namespace sharing. On a
single-namespace Kubernetes node this costs nothing; the point is that the
"node-global like containerd's content store" framing in the design doc is
not accurate about containerd.

---

## 2. Implementation flaws (fixable in this branch)

Ordered by how much of the measured gap they account for.

### I1. Header verification defeats the read path.

`fs/reader.(*file).Verify` reads the file's tar header through
`SpanManager.GetContents` on first open (default `disable_verification =
false`). With the chunk index attached that read resolves to a meta chunk,
which under S2 is almost never resident, so `getContentsCAS` falls back to
`getContentsFromSpans` and fetches the entire span. The payload chunk hit
that follows saves nothing, because the span is already local.

Fix options, in increasing ambition:

* Satisfy `Verify` from the chunk index artifact. The index is bound to the
  layer and zTOC digests and verified by checksum, so a header carried
  inside it is as trustworthy as one inflated from the span. Headers are
  2–4 % of layer bytes; carrying them makes the artifact larger but removes
  every header fetch on a warm node.
* Key headers per file (one meta segment per header) so a changed mtime
  poisons 512 bytes instead of a 64 KiB packed chunk. Removes the poisoning
  on the read path; does nothing for S1 on the background path.

Neither changes S1: the background fetcher still fetches any span with a
changed header in it.

### I2. Background-fetched spans are never published.

`FetchSingleSpan` only calls `markChunkedIfResident`; it never calls
`schedulePublish`. Probe: after background-fetching a cold three-span layer,
the store held 0 of 31 chunks. Section 5 of the design doc ("a fully
background-fetched layer ends up 100 % chunked") is not implemented. Since
background fetch is where most registry bytes go, the cache is populated
only by on-demand reads, and the next related image has little to reuse.

Fix: publish from the background path, ideally by cutting chunks from the
inflate buffer in `fetchAndCacheSpan` rather than re-reading the cache
file. Cost: one SHA-256 pass plus one inflate for compressed-only spans on
every background span, which is CPU the design doc currently does not
budget.

### I3. The tests model a rebuild that cannot happen.

`TestCASCrossLayerReuse` builds the "rebuilt" layer from `testutil.File`
entries with identical mtimes, so its meta chunks reuse perfectly and the
test asserts zero registry reads. Real rebuilds (S2) would fail that
assertion on the first `Verify`. Add a fixture that bumps mtimes on a
majority of entries, and a test that reads a file after a rebuild and
counts spans fetched.

### I4. Memory is bounded but not "zero regression".

* `publish_queue_bytes` defaults to 128 MiB of Go heap. Under disk pressure
  the queue fills before dropping. For a maintainer whose stated priority is
  OOM avoidance this is the first number they will see. 16–32 MiB, or a
  blocking `Submit`, is defensible.
* Each `publishSpan` holds the span buffer (~4 MiB), a copy of every
  non-resident chunk (~4 MiB), possibly a neighbour span, and a second
  inflate buffer for compressed-only spans: roughly 12 MiB per publication,
  two per layer, with **no daemon-wide cap**. A node mounting a 30-layer
  image can transiently allocate several hundred MiB. Add a global
  semaphore and cut chunks by slicing the span buffer instead of copying.
* Steady state is genuinely flat: per attached layer only a bool per span on
  the heap, a 100–200 KB file-backed mapping, and a 32 B × chunks record in
  bbolt on disk. This part of the design doc's claim holds.

### I5. Cap semantics disagree between doc and code.

The design doc bounds the *retained* tier by `max_bytes` and says pinned
bytes are "≤ today's span-cache disk". `Store.Publish` caps pinned plus
retained. Once mounted layers alone exceed `max_bytes`, `Publish` returns
`ErrStoreFull`, chunks stop being written, and spans silently stay on the
per-layer path. `Stats.SkippedFull` counts this but no metric exports it.
Pick one semantics, document it in `config/fs.go`, and export the counter.

### I6. `hits` over-counts.

`Store.Pin` increments `hits` on every attach, including re-attaching the
same layer key after LRU eviction or daemon restart. A single image
re-mounted twice is promoted to the protected tier, which contradicts the
design doc's "exact evidence that a second image wanted it". Key `hits` on
distinct layer digests, or on distinct image references.

### I7. `FetchSingleSpan` races the state machine.

`markChunkedIfResident` is documented as requiring `s.mu`, but
`FetchSingleSpan` calls it without the lock. `span.setState` is
validate-then-store, not compare-and-swap. A concurrent on-demand read can
move `unrequested → requested` between the validate and the store, after
which the background goroutine stores `chunked` over an in-flight fetch; the
fetch's own `setState(uncompressed)` then fails and the read returns an
error once. Take `s.mu` around the check, as `ResolveSpan` already does.

### I8. `SpanManager.cas` is read without synchronization.

`GetContents`, `FetchSingleSpan` and `ResolveSpan` read `m.cas` while
`closeCAS` writes `nil`. Reads after `MNT_FORCE` should not happen, but it
is a data race under the Go memory model and `-race` would flag it under
the right interleaving. An atomic pointer fixes it.

### I9. Read-path syscall amplification.

`getContentsCAS` opens and closes a chunk file per segment; today's
directory cache keeps an fd LRU (`MaxCacheFds`) and reuses descriptors.
`allChunksResident` stats every chunk of a span, and `publishSpan` stats
every chunk again. Cheap individually, but a hot FUSE read path on a layer
with thousands of packed segments will notice. Add a small fd cache keyed
by digest.

### I10. Cold-path write amplification.

On a miss the span is written to the per-layer cache (as today), read back,
cut, written again as chunk files, then the per-layer copy is deleted.
Twice the write I/O of today for every cold span, plus a second inflate
when only the compressed copy exists. Cutting from the inflate buffer (see
I2) removes the read-back and one of the writes.

### I11. Smaller items.

* `Resolver.Close` is never called by the daemon; the publisher queue is
  dropped at exit (documented, harmless).
* No `soci cas status` or `prune` CLI; bbolt's exclusive lock means it
  needs an RPC.
* Fixed-width custom binary format where the rest of the project uses
  FlatBuffers; maintainers will likely ask for consistency.
* `ResolveSpan` was changed from `defer s.mu.Unlock()` to explicit unlocks
  to call `schedulePublish` outside the lock; correct today, fragile on the
  next edit.

---

## 3. Verdict

### What blocks merging regardless of code quality

**S1 and S2 together.** The idea's stated value is 49–85 % registry byte
reuse across a patch bump. What the runtime can realize on those same
images, after fixing every implementation flaw above, is bounded by
"spans fully reusable including headers": 0 %, 4 %, 1 %, 27 %, 26 %,
43 %. The bound comes from gzip checkpoints and tar mtimes, neither of
which SOCI controls. Any upstream proposal has to lead with the second set
of numbers, and those numbers do not justify a new artifact format, a
node-global store, a new span state, and ~5 000 lines.

**S3.** The only mode with warm-start value is a retained cache. The
design's byte cap with pinning is the cleanest boundary available, and the
lifecycle code is correct (unmount → `layer.close` → `SpanManager.Close` →
`Unpin` → delete when `max_bytes = 0`; nothing cache-like ever lives in the
heap). But whether a size-capped retained tier is acceptable at all is the
maintainer's call, and the comment on #1869 reads as "show me the boundary
and I'll consider it", not as agreement. That has to be settled in the
discussion before code review is worth anyone's time.

### What would change the verdict

1. Re-measure with I1 and I2 fixed, on the same six pairs, reporting
   **spans fully reusable including headers** and **registry bytes per
   warm start**, not chunk-level reuse.
2. Show start-latency (p50/p99) on a warm node for a rebuilt image, since
   that is the metric SOCI is judged on. Under S2 the expectation is "no
   change"; if that is the result, the proposal is a throughput feature and
   should be pitched as one.
3. Get an explicit ruling on S3 from the maintainers with the `max_bytes`
   semantics from I5 written down.
4. Only then fix I3–I11.

### What the branch does get right

* No content in the Go heap, ever. The maintainer's "GRPC will hold onto
  such caches forever" cannot happen here.
* The unpin boundary is the same event that deletes today's span cache
  directory, verified in code.
* No TTL, no collector goroutine, deterministic and inspectable eviction.
* Span digests really are useless as a cross-version key (0 % on four of
  six pairs); that finding stands and is worth posting on #1869 on its own.
