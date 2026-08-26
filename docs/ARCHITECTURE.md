# Architecture

## 1. Problem separation

SOCI spans and CAS chunks solve different problems.

- A **span** is a checkpoint-bounded region that SOCI can fetch and inflate from a compressed layer.
- A **semantic chunk** is a content-addressed region of an uncompressed regular-file payload that can be reused across layers and images.

Compressed span digests are tied to compression state and checkpoint placement. They only deduplicate byte-identical compressed spans. This project uses SHA-256 over uncompressed payload bytes instead.

## 2. Semantic domains

Every regular file is an independent chunking domain. The chunker resets at the payload start and cannot cross into another file.

This produces the central deterministic invariant:

> If a regular file has the same payload bytes in two OCI layers, it produces the same chunk sequence and digests regardless of tar offset, file order, path metadata, timestamps, permissions, compression output, or surrounding files.

Tar headers, padding, directories, symlinks, devices, and whiteouts are excluded from the content store. Their meaning remains in the zTOC and layer metadata.

## 3. File policy

- Files below the tiny threshold are sparse gaps by default.
- Files at or below 1 MiB become one SHA-256 object.
- Larger files use file-scoped FastCDC by default.
- NSeq-1M and fixed chunking are available for evaluation.

No chunk crosses a file boundary. Splitting a cross-file chunk can never reduce reusable payload bytes: if the combined chunk matched, both pieces match; if only one file remains unchanged, the split recovers that file's bytes.

## 4. One-pass build

`pkg/layer.Build` consumes an uncompressed tar stream once. `pkg/layer.NewSink` exposes the same builder as an `io.Writer`, allowing SOCI's decompression loop to write simultaneously to its zTOC logic and the semantic builder.

For every regular-file payload, the builder:

1. records its absolute uncompressed tar offset;
2. selects whole-file or CDC policy;
3. detects boundaries;
4. updates SHA-256 in streaming slices;
5. emits fixed-width index entries;
6. discards no extra copy of the complete layer.

The exact CAS requirement imposes an `Omega(n)` byte-inspection lower bound because every payload byte must influence a collision-resistant digest. The goal is therefore one sequential pass with minimal boundary overhead, not sublinear total processing.

## 5. Index

The v2 artifact contains:

- compressed layer digest;
- zTOC digest;
- fixed-width entry records;
- fixed-width file records;
- a path string table;
- a full-file SHA-256 checksum.

Entries are sorted by absolute uncompressed offset and may have gaps. Runtime binary search returns only overlapping semantic chunks; gaps deliberately fall back to SOCI.

## 6. Runtime

`pkg/runtime.Overlay` partitions each request into CAS and backing segments.

- A warm entry is read from a local immutable object.
- A miss or sparse gap is read from the backing `io.ReaderAt`.
- A partial miss does not fetch extra bytes to complete a chunk.
- `ObserveAvailable` publishes only entries fully contained in bytes SOCI already inflated for demand.
- Any cache error or corruption falls back to backing data.

The cache is an optimization, never an authoritative data source.

## 7. Cache lifecycle

Objects are partitioned by a caller-defined trust-domain namespace. Publication is:

```text
temporary file -> exact-length gate -> SHA-256 gate -> optional fsync -> atomic rename
```

Eviction uses:

```text
hard global byte cap + optional namespace cap + LRU-2
```

One-hit objects are eviction candidates before repeatedly used objects. Open objects are pinned until their handles close.

## 8. Failure behavior

| Failure | Behavior |
|---|---|
| Index missing | Existing SOCI path |
| Index checksum invalid | Reject artifact |
| Layer/zTOC binding mismatch | Reject attachment |
| Cache object missing | Backing span path |
| Cache object corrupt | Delete/invalidate and fall back |
| Cache full | Evict; if impossible, skip publication |
| Chunk crosses spans | Publish only when complete bytes are already available |
| Feature disabled | Existing SOCI behavior |
