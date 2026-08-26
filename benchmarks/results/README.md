# Raw performance evidence

- `environment.txt`: benchmark host and Go environment.
- `fastcdc-before-after.txt`: same-host v0.1 reference loop versus optimized FastCDC.
- `chunker-profiles.txt`: fixed, FastCDC target profiles, and NSeq throughput.
- `runtime-paths.txt`: warm descriptor cache, cold coalesced read, and publication benchmarks.
- `coalescing-comparison.txt`: 16 segmented calls versus one coalesced call.
- `warm-sequential-by-chunk.txt`: runtime cost by object/chunk size.
- `algorithms-1.json`–`algorithms-3.json`: controlled layer-version algorithm runs.
- `fastcdc-target-grid.jsonl`: three runs for each FastCDC target.
- `selection-summary.json`: machine-readable medians and selected profile.

The fixture tar files are intentionally not retained in the source archive; `scas-fixture` deterministically regenerates them.
