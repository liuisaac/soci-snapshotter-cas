# Chunking algorithm

## Production profile

The default chunker is normalized FastCDC within each regular-file payload:

- minimum: 128 KiB;
- target: 512 KiB;
- maximum: 2 MiB;
- normalization: two additional mask bits before the target and two fewer after it;
- whole-file objects: regular files through 1 MiB.

Chunking always resets at a regular-file boundary. Tar headers, padding, paths, modes, timestamps, symlinks, and whiteouts do not enter payload digests.

The optimized scanner is boundary-equivalent to the reference implementation. It bulk-skips the guaranteed minimum region, scans strict and loose normalization regions separately, and unrolls four Gear updates/tests per loop body. `TestOptimizedFastCDCMatchesReference` verifies offsets, lengths, flags, and SHA-256 digests across random, constant, and repetitive inputs.

## Why 512 KiB

The deterministic target grid produced:

| Target | Reuse | Entries |
|---:|---:|---:|
| 256 KiB | 98.964% | 176 |
| 512 KiB | 98.334% | 88 |
| 1 MiB | 97.770% | 43 |
| 2 MiB | 92.080% | 22 |

512 KiB is the practical knee: it halves the 256 KiB object count for a 0.63 percentage-point reuse reduction, while retaining 0.56 points more reuse than 1 MiB. The profile remains configurable and must be retested on the production image corpus.

## Fixed-size control

Fixed chunking is retained as a speed-only baseline. It reached the highest scanning throughput but reused only 40.206% after a one-byte insertion because all subsequent boundaries shifted.

## NSeq-1M research profile

The sequence-first implementation retains its probability-derived parameters:

- minimum 256 KiB;
- target 1 MiB;
- rescue 2 MiB;
- maximum 4 MiB;
- ten-byte monotone anchors before the target;
- nine-byte anchors after the target;
- an 18-bit Gear rescue in the late region.

It is deterministic and bounded, but the scalar implementation was much slower than optimized FastCDC on the retained benchmark and is therefore opt-in.

## Exact-content lower bound

Boundary detection can skip or vectorize work, but exact content addressing still requires every indexed payload byte to affect a collision-resistant digest. Total exact CAS construction therefore remains \(\Omega(n)\) in payload size.
