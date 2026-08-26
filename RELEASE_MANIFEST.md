# Release manifest: 0.2.0-performance

This source release contains:

- semantic, regular-file-scoped cross-image/cross-layer CAS indexing;
- empirically selected normalized FastCDC at 128 KiB / 512 KiB / 2 MiB;
- whole-file objects through 1 MiB;
- optimized streaming boundary detection and SHA-256;
- experimental NSeq-1M and fixed-size controls;
- one-pass tar-aware build integration and a SOCI-facing sink;
- a checksummed, source-bound, mmap-backed sparse index;
- namespaced, digest-verified storage with quotas and LRU-2 eviction;
- optional LRU descriptor caching;
- allocation-reduced lookup/planning and coalesced backing misses;
- bounded asynchronous cache publication;
- operational CLIs, tests, race checks, deterministic fixtures, and retained raw benchmarks;
- SOCI build/read integration templates.

See `BENCHMARKS.md` for the selection evidence and `benchmarks/results` for raw outputs.
