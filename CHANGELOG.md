# Changelog

## 0.2.0-performance - 2026-08-25

Performance-focused release:

- selected a 128 KiB / 512 KiB / 2 MiB normalized FastCDC profile from a target grid;
- replaced interface-dispatched byte scanning with an exact, unrolled normalization-region scanner;
- added pooled streaming buffers and optimized fixed-size processing;
- added caller-owned `LookupInto` and `PlanInto` paths;
- coalesced adjacent cache misses and sparse gaps into larger backing reads;
- added bounded asynchronous publication with duplicate suppression;
- added optional LRU caching of immutable object descriptors;
- made shared object `Read`/`Seek` positions handle-local and concurrency-safe;
- added performance equivalence, coalescing, publisher, and descriptor-cache tests;
- added same-host before/after, target-grid, reuse, warm-read, coalescing, and publication benchmarks.

## 0.1.0 - 2026-08-24

Initial semantic-CAS subsystem release.
