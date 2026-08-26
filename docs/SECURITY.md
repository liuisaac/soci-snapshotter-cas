# Security and isolation

## Trust domains

A SHA-256 digest proves byte identity, not authorization. Callers must select a namespace representing the permitted sharing boundary, such as:

```text
registry authorization scope / tenant / cluster trust domain
```

The store hashes the namespace into its directory name and retains a protected metadata file to detect collisions or corruption.

## Publication

Objects become visible only after:

1. exact-length validation;
2. SHA-256 verification against the claimed key;
3. close and optional fsync;
4. atomic rename into the immutable object path.

Concurrent verified publishers may replace each other safely because the digest gate proves identical bytes.

## Reads and corruption

`VerifyOnOpen` hashes each object on its first use after process start. Size mismatches or digest mismatches invalidate the object. Runtime treats every cache error as a miss and returns to the backing SOCI path.

The index itself has a full-file checksum and is bound to both the compressed layer digest and zTOC digest.

## Filesystem permissions

The cache root and namespace object directories are created with owner-only permissions. The snapshotter daemon should be the only writer. Cache content does not carry file names, ownership, permissions, or executable bits; those remain layer/zTOC metadata.

## Denial-of-service controls

- Hard node byte cap.
- Optional per-namespace byte caps.
- LRU-2 pollution resistance.
- Configured hard maximum: 2 MiB in the production profile and 4 MiB in the opt-in NSeq profile.
- Tiny-file exclusion by default.
- No extra backing reads to complete partial chunks.
