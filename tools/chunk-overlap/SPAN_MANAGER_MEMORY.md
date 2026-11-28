# What the span manager keeps in memory

This note is about what the maintainer meant by "concerns about the span manager and how it specifically retains memory". Line numbers are from upstream `awslabs/soci-snapshotter` at `0f4344c` (2026-11-19).

## Per mounted layer, for as long as the layer is mounted

| What | Where | Size | Released |
|---|---|---|---|
| **zinfo checkpoints, each with a 32 KiB window** | `ztoc.Zinfo()` → `blob_to_zinfo` mallocs `index->list` in C (`ztoc/compression/gzip_zinfo.c:622-648`), and `struct gzip_checkpoint` holds `window[WINSIZE]` (`gzip_zinfo.h:86-91`) | about 32 KiB per span, so about 8 MiB per GB of uncompressed layer. A 6 GB PyTorch image is roughly 48 MiB of C heap. | **Never, today.** `GzipZinfo.Close` (`gzip_zinfo.go:69-72`) calls `C.free(i.cZinfo)`, which frees the struct and not `index->list`. `free_zinfo` (`gzip_zinfo.c:151`) would free both but isn't called. Open upstream: #2119 "ztoc: free the checkpoint list in GzipZinfo.Close". |
| The windows also stay put after every span is uncompressed | `SpanManager.zinfo` (`span_manager.go:51`) | same as above | A window is only needed to inflate its span. Once the span is `uncompressed` (`span.go`), it's dead weight. Nothing frees it until `Close`. |
| `[]*span` with offsets, an `atomic.Value` state and a `sync.Mutex` | `buildAllSpans` (`span_manager.go:128`) | about 100 B per span | `Close`, or GC |
| `ztoc` (`SpanDigests`, and the TOC header fields) | `m.ztoc` (`span_manager.go:54,109`). `ztoc.Checkpoints = nil` (:81) and `ztoc.TOC.FileMetadata = nil` (`fs/layer/layer.go:373`) drop the big parts | 32 B per span plus a little | GC after the layer is closed |

The lifetime is set by `fs/layer/layer.go`. `layerCache` is a refcounted LRU of `resolve_result_entry` = 30 layers (`:82`, `:155`). `layer.close` (`:530`) runs only when the entry is evicted **and** its last `done()` has fired. That happens at `fs.Unmount`, which runs on `Cleanup` after `Remove` because the service always sets async remove. Layers that were pre-resolved but never mounted (`fs/fs.go` preresolver) sit in that LRU, holding all of the above, until 30 newer layers push them out. `runtime.SetFinalizer` (`span_manager.go:121`) is only a backstop, and it only runs when the GC collects the manager.

## Per read, transient, with no daemon-wide cap

| What | Where | Size |
|---|---|---|
| Compressed span buffer | `fetchSpanWithRetries`, `make([]byte, compressedSize)` (`:410`) | up to about 4 MiB / compression ratio, typically 1.5–2 MiB |
| Uncompressed span buffer | `uncompressSpan` → `ExtractDataFromBuffer` (`:437`, `gzip_zinfo.go:107`) | about 4 MiB |
| Compressed span re-read from disk on `fetched → uncompressed` | `io.ReadAll(r)` (`:322`) | about 1.5–2 MiB, plus the 4 MiB above |
| Reader returned to FUSE | `bytes.NewReader(uncompSpanBuf[...])` (`:340`), `bytes.NewBuffer(uncompBuf[...])` (`:350`) | **pins the whole 4 MiB span** for the length of a read that may be a few KB |
| One goroutine per span in the range | `GetContents` `eg.Go` (`:234`) | a read across k uncached spans holds k × (about 6 MiB) at once |

Nothing limits this across layers. N concurrent cold reads on M layers is about N × 6 MiB live, and Go's GC (default `GOGC=100`) lets the heap grow to about twice that before it collects. The background fetcher calls `FetchSingleSpan` (`:156`), which keeps compressed data only, so it adds about 2 MiB per in-flight span. Spans already uncompressed are served from the cache file with `cache.Direct()` (`layer.go:376`, `cache/cache.go:228-236`) and cost no heap.

## How a global chunk cache changes this

**Better:**
- Reads that hit resident chunks go straight from a file, with no compressed or uncompressed span buffers.
- If the fetch unit shrinks from 4 MiB spans to deflate blocks or chunks, the per-read transient shrinks with it.
- A store that knows a span is fully resident could drop that span's 32 KiB window. That fix (freeing windows of uncompressed spans, plus #2119) is worth doing **on its own, before any CAS work**. It's small, easy to defend, and gives the maintainers what they asked for.

**Worse, unless designed against it:**
- **Per-layer chunk index and block table.** Roughly 32 B per chunk plus 24 B per deflate block. A 6 GB image has tens of thousands of chunks and about 100K blocks (at about 64 KiB uncompressed each), so a few MiB on the heap. mmap it from a file instead.
- **Node-wide digest → location index and refcounts.** These grow with everything on the node, not with mounted layers. They have to live on disk (bbolt or files), never in a Go map.
- **Hash and verify buffers.** A missed chunk is inflated, SHA-256'd and checked before it's served, so a buffer of up to 2 MiB per in-flight chunk.
- **zstd at rest** (needed to pass the disk check, see `README.md`). Each zstd encoder holds several MiB of state, and so does each decoder to a lesser degree. Use a small fixed pool shared by the daemon, not one per layer or per goroutine.
- **Window rebuild** for block-granular entry. 32 KiB per in-flight fetch. Small, but it has to be read from resident chunks, so that's another file read per miss.

**The pitch that answers the maintainer:** one daemon-wide semaphore over every inflate, hash, compress and publish buffer, with an RSS ceiling in config. Nothing node-wide lives on the heap. Windows are freed as spans become resident. Then show peak RSS for a 30-layer pull on main versus the branch.
