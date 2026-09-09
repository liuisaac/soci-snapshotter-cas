/*
   Copyright The Soci Snapshotter Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

// Package cas implements a node-global, content-addressed cache of
// uncompressed file-payload chunks shared across layers and images.
//
// See docs/design-docs/chunk-cache/README.md for the design and the
// measurements that motivate it. In short: SOCI span digests are digests of
// compressed bytes and give ~0 % reuse across image rebuilds, whereas
// content-defined chunks over uncompressed regular-file payloads give 49-85 %
// on typical Debian-based images. The chunk index (index.go) is a sibling
// artifact to the zTOC, the store (store.go) keeps chunks on disk under a
// pinned/retained two-tier lifecycle with no time-based eviction, and the span
// manager consults the store before touching spans.
package cas

// ChunkerParams are the size parameters of normalized FastCDC.
//
// Min is the guaranteed minimum chunk size (the scanner skips it entirely),
// Target is the expected chunk size, Max is the hard cap. Between Min and
// Target the scanner uses a stricter mask (two more bits than the target mask)
// and between Target and Max a looser one (two fewer bits), which is the
// "normalized" variant of FastCDC from Xia et al., USENIX ATC 2016.
type ChunkerParams struct {
	Min    int
	Target int
	Max    int
}

const (
	// KiB is 1024 bytes.
	KiB = 1024
	// MiB is 1024 KiB.
	MiB = 1024 * KiB
)

// DefaultLargeParams is the profile used inside large files. Measured on six
// image pairs, 512 KiB is the knee between object count and reuse.
var DefaultLargeParams = ChunkerParams{Min: 128 * KiB, Target: 512 * KiB, Max: 2 * MiB}

// DefaultSmallParams is the profile used for the packed stream of small files.
// 64 KiB keeps reuse within one point of per-file objects while cutting the
// object count roughly 3x.
var DefaultSmallParams = ChunkerParams{Min: 16 * KiB, Target: 64 * KiB, Max: 256 * KiB}

// Validate reports whether the parameters are usable.
func (p ChunkerParams) Validate() error {
	switch {
	case p.Min <= 0 || p.Target <= 0 || p.Max <= 0:
		return errBadParams
	case p.Min > p.Target || p.Target > p.Max:
		return errBadParams
	case p.Target&(p.Target-1) != 0:
		return errBadParams // target must be a power of two so the masks are well defined
	}
	return nil
}

// gearTable is the FastCDC Gear hash table. It is generated deterministically
// from a fixed seed with xorshift64 so that chunk boundaries, and therefore
// chunk digests, are identical on every build host forever. Changing this
// table is a format change.
var gearTable = func() [256]uint64 {
	var t [256]uint64
	x := uint64(0x9E3779B97F4A7C15)
	for i := range t {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		t[i] = x
	}
	return t
}()

func log2(v int) uint {
	n := uint(0)
	for v > 1 {
		v >>= 1
		n++
	}
	return n
}

// masks returns the strict and loose boundary masks for the target size.
func (p ChunkerParams) masks() (strict, loose uint64) {
	bits := log2(p.Target)
	strict = ((uint64(1) << (bits + 2)) - 1) << (64 - (bits + 2))
	loose = ((uint64(1) << (bits - 2)) - 1) << (64 - (bits - 2))
	return strict, loose
}

// Cut returns the length of the next chunk at the start of data.
//
// ok is false when no decision can be made yet: data is shorter than Max, no
// boundary was found, and the caller has not signalled EOF. Callers that
// buffer at least Max bytes (or reach EOF) always get a decision, so the
// scanner runs exactly once per chunk.
func (p ChunkerParams) Cut(data []byte, eof bool) (n int, ok bool) {
	ln := len(data)
	if ln == 0 {
		return 0, false
	}
	if ln <= p.Min {
		if eof {
			return ln, true
		}
		return 0, false
	}
	limit := ln
	if limit > p.Max {
		limit = p.Max
	}
	normal := p.Target
	if normal > limit {
		normal = limit
	}
	strict, loose := p.masks()
	var fp uint64
	i := p.Min
	for ; i < normal; i++ {
		fp = (fp << 1) + gearTable[data[i]]
		if fp&strict == 0 {
			return i + 1, true
		}
	}
	for ; i < limit; i++ {
		fp = (fp << 1) + gearTable[data[i]]
		if fp&loose == 0 {
			return i + 1, true
		}
	}
	if ln >= p.Max {
		return p.Max, true
	}
	if eof {
		return ln, true
	}
	return 0, false
}
