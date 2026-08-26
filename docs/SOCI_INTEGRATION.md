# Integrating with Isaac's SOCI branch

This repository is a standalone module so the subsystem can be built and reviewed independently. The following hooks replace the scaffold's whole-inflated-layer FastCDC pass and refcount/TTL store.

## 1. Add the module locally

Place this repository under Isaac's fork, for example:

```text
soci-snapshotter/
  semantic-cas/
```

Add to the parent `go.mod` during development:

```text
require github.com/liuisaac/soci-snapshotter-cas/semanticcas v0.0.0
replace github.com/liuisaac/soci-snapshotter-cas/semanticcas => ./semantic-cas
```

A published module or copied packages can replace the local `replace` later.

## 2. Build-side hook: feed the existing inflate loop

Do not invoke `BuildIndexFromReaderAt` over a second inflated layer.

Before the existing zTOC build/inflate loop starts:

```go
semanticSink := layer.NewSink(layer.Options{
    Chunker:       chunker.DefaultConfig(), // file-scoped FastCDC
    TinyThreshold: 4 * chunker.KiB,
    WholeFileMax:  1 * chunker.MiB,
    LayerDigest:   compressedLayerDigest,
    ZTOCDigest:    ztocDigest,
})
```

At the point where each uncompressed byte buffer is already produced for zTOC/tar processing, write the exact same bytes to the sink:

```go
if _, err := semanticSink.Write(inflatedBytes); err != nil {
    semanticSink.CloseWithError(err)
    return err
}
```

After the inflate loop reaches clean EOF:

```go
if err := semanticSink.Close(); err != nil {
    return err
}
manifest, stats, err := semanticSink.Result()
if err != nil {
    return err
}
if err := index.WriteFile(casIndexPath, manifest); err != nil {
    return err
}
```

This is one decompression pass. `layer.Sink` performs tar parsing, file-boundary resets, boundary detection, and SHA-256 concurrently behind pipe backpressure.

Publish the resulting index as an OCI artifact with:

```text
application/vnd.soci.semantic-cas-index.v2
```

Reference it beside the zTOC and record both source digests.

## 3. Mount-side artifact validation

When resolving the semantic index:

1. open it with `index.Open`, which verifies layout and checksum;
2. compare `LayerDigest()` with the mounted layer digest;
3. compare `ZTOCDigest()` with the selected zTOC artifact;
4. reject and continue with stock SOCI on any failure.

## 4. Replace refcount/TTL cache ownership

Create one node-global store:

```go
contentStore, err := store.Open(store.Config{
    Root:              cfg.SemanticCASRoot,
    MaxBytes:          cfg.SemanticCASMaxBytes,
    VerifyOnOpen:      true,
    MaxOpenFiles:      cfg.SemanticCASMaxOpenFiles, // e.g. 512
    NamespaceMaxBytes: tenantQuotas,
})
publisher := semanticruntime.NewPublisher(contentStore, semanticruntime.PublisherConfig{
    Workers:        cfg.SemanticCASPublishWorkers,   // e.g. 2-4
    QueueDepth:     cfg.SemanticCASPublishQueue,     // e.g. 64
    MaxQueuedBytes: cfg.SemanticCASPublishQueueBytes, // e.g. 128 MiB
})
```

Do not `Ref` all layer digests at mount and `Unref` at unmount. The cache is safely reconstructible and should be governed by hard capacity plus LRU-2. Open objects are pinned automatically.

The namespace must represent the authorized sharing domain. Do not silently share across unrelated tenants.

## 5. Span-manager backing adapter

Keep the stock span path as the authoritative reader. Add a small `io.ReaderAt` adapter that calls the existing non-CAS span method directly:

```go
type spanBacking struct { manager *SpanManager }

func (b spanBacking) ReadAt(p []byte, off int64) (int, error) {
    rc, err := b.manager.getContentsFromSpans(
        compression.Offset(off),
        compression.Offset(off+int64(len(p))),
    )
    if err != nil { return 0, err }
    defer rc.Close()
    return io.ReadFull(rc, p)
}
```

Attach an overlay:

```go
overlay, err := semanticruntime.New(semanticruntime.Config{
    Index:             semanticIndex,
    Store:             contentStore,
    Namespace:         trustDomain,
    Backing:           spanBacking{manager: m},
    PopulateFullReads: true,
    Publisher:         publisher,
})
```

Then the feature-on `GetContents(start,end)` can return a section over the overlay:

```go
size := int64(end - start)
r := io.NewSectionReader(overlay, int64(start), size)
return ioutils.NewSectionReadCloser(r, io.NopCloser(nil)), nil
```

Use the project's existing read-closer helper or a trivial no-op closer; the exact wrapper depends on the branch's utilities.

## 6. Publish already-inflated spans without extra fetches

Whenever `inflateSpanTransient` produces a complete span buffer because of application demand, call:

```go
_, err := overlay.ObserveAvailable(
    context.Background(),
    uint64(span.startUncompOffset),
    inflatedSpanBytes,
)
```

Only chunks fully contained in that buffer are published. A chunk crossing a span boundary is deferred; never fetch or inflate a neighbor solely to complete it.

If the existing bounded inflate LRU already contains every span covering an edge chunk, the manager may concatenate those resident bytes and call `ObserveAvailable` on the combined window. This is optional and must not trigger additional span work.

## 7. Feature flags and fallback

Recommended configuration:

```text
semantic_cas.enabled
semantic_cas.root
semantic_cas.max_bytes
semantic_cas.namespace_mode
semantic_cas.verify_on_open
semantic_cas.max_open_files
semantic_cas.publish_workers
semantic_cas.publish_queue
semantic_cas.publish_queue_bytes
semantic_cas.tiny_threshold
semantic_cas.whole_file_max
semantic_cas.algorithm
```

Every hook must be nil/feature guarded. With no valid semantic index or store, execute the stock SOCI path. Cache and artifact errors should be metrics plus fallback, not mount failures, unless an operator explicitly configures strict mode.

## 8. Metrics

Export at least:

- CAS hit/miss count and bytes;
- backing bytes avoided;
- chunks submitted, published, dropped by queue pressure, and skipped by quota;
- publication queue depth and queued bytes;
- coalesced backing-read count;
- corruption fallbacks;
- build time by phase;
- index size and entry count;
- cache bytes, objects, evictions, and namespace totals.

At daemon shutdown, close the publisher before the store so accepted work drains cleanly:

```go
_ = publisher.Close()
_ = contentStore.Close()
```

## 9. Rollout gate

Before enabling by default:

1. run `scas-eval` on related production image families;
2. compare file-scoped FastCDC, NSeq, and fixed;
3. run containerd/SOCI cold and warm startup tests;
4. verify no increase in registry bytes on cold partial reads;
5. test concurrent mounts and cache pressure;
6. validate trust-domain configuration.
