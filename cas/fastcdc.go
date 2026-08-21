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

// Package cas implements a content-addressed cache (CAS) overlay for SOCI.
//
// SCAFFOLD / REFERENCE CODE. This is a canary implementation intended to be
// read and rewritten by humans, not merged as-is. It is deliberately
// self-contained and additive: it does not change any existing ztoc schema,
// wire format, or public signature.
//
// The overlay decouples two ideas that stock SOCI conflates:
//
//   - span  = an offset-defined range of the uncompressed layer stream, whose
//     boundaries are fixed by the gzip checkpoint grid (default 4 MiB). The span
//     is the only unit we can actually fetch+inflate, because DEFLATE can only
//     be resumed from a checkpoint. It is per-layer and cannot be deduplicated.
//   - chunk = a content-defined range produced by FastCDC over the *inflated*
//     bytes. Chunk boundaries re-sync after insertions/deletions, so identical
//     content shared across layers hashes to the same digest and is stored once.
//
// This file implements the chunk-boundary half: a proper normalized FastCDC.
package cas

import (
	"io"
)

// FastCDC target sizes. Chosen to sit *within* a 4 MiB span so that the common
// case is "a handful of chunks per span": ~1 MiB average, 256 KiB floor, 4 MiB
// ceiling. These are independent of span size on purpose — that independence is
// the whole point of the overlay (tune dedup granularity without adding
// checkpoints / RAM).
const (
	MinChunkSize = 256 * 1024      // 256 KiB
	AvgChunkSize = 1 * 1024 * 1024 // 1 MiB
	MaxChunkSize = 4 * 1024 * 1024 // 4 MiB

	// normalization strength from the FastCDC paper (NC-2). Higher => tighter
	// chunk-size distribution around AvgChunkSize.
	normalization = 2
)

// gearTable is the 256-entry random table used by the Gear rolling hash. It is
// generated deterministically (splitmix64) so that chunk boundaries are
// reproducible across builds and machines — a build on one host must produce
// byte-identical chunk digests to a build on another, or cross-node dedup
// breaks.
var gearTable = buildGearTable(0x9e3779b97f4a7c15)

func buildGearTable(seed uint64) [256]uint64 {
	var t [256]uint64
	x := seed
	for i := range t {
		// splitmix64
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		t[i] = z
	}
	return t
}

// masks derived from AvgChunkSize. maskS is stricter (more 1-bits) and is used
// below the average to discourage early cuts; maskL is looser and is used above
// the average to force cuts sooner. This is normalized chunking.
var (
	maskS = mask(logBase2(AvgChunkSize) + normalization)
	maskL = mask(logBase2(AvgChunkSize) - normalization)
)

func logBase2(n int) uint {
	var b uint
	for n > 1 {
		n >>= 1
		b++
	}
	return b
}

// mask returns a value with the given number of low bits set to 1, spread to
// the high end of a 64-bit word as FastCDC expects for its `fp & mask == 0`
// judgement.
func mask(bits uint) uint64 {
	// Spread the set bits across the top of the 64-bit fingerprint so the Gear
	// hash's high-entropy bits drive the decision.
	var m uint64
	for i := uint(0); i < bits; i++ {
		m |= uint64(1) << (63 - i)
	}
	return m
}

// Chunk is a content-defined range within the uncompressed layer stream.
type Chunk struct {
	Offset uint64 // uncompressed offset of the first byte
	Length uint32 // chunk length in bytes
}

// cut returns the length of the next chunk at the front of data using
// normalized FastCDC. data may be shorter than MaxChunkSize (tail of stream).
func cut(data []byte) int {
	n := len(data)
	if n <= MinChunkSize {
		return n
	}
	if n > MaxChunkSize {
		n = MaxChunkSize
	}
	normalSize := AvgChunkSize
	if normalSize > n {
		normalSize = n
	}

	var fp uint64
	i := MinChunkSize
	// stricter mask below the average
	for ; i < normalSize; i++ {
		fp = (fp << 1) + gearTable[data[i]]
		if fp&maskS == 0 {
			return i
		}
	}
	// looser mask above the average
	for ; i < n; i++ {
		fp = (fp << 1) + gearTable[data[i]]
		if fp&maskL == 0 {
			return i
		}
	}
	return n
}

// Chunker streams FastCDC chunks out of an io.Reader. It keeps at most ~2×
// MaxChunkSize buffered, so its memory is bounded regardless of stream size —
// which matters because the build pass runs over a fully-inflated layer.
type Chunker struct {
	r   io.Reader
	buf []byte
	off uint64 // uncompressed offset of buf[0]
	eof bool
	err error
}

// NewChunker returns a Chunker over r.
func NewChunker(r io.Reader) *Chunker {
	return &Chunker{
		r:   r,
		buf: make([]byte, 0, 2*MaxChunkSize),
	}
}

// fill tops the buffer up to at least MaxChunkSize bytes (unless EOF).
func (c *Chunker) fill() {
	if c.eof || c.err != nil {
		return
	}
	// grow to capacity and read into the tail
	for len(c.buf) < MaxChunkSize {
		want := 2*MaxChunkSize - len(c.buf)
		start := len(c.buf)
		c.buf = c.buf[:start+want]
		n, err := io.ReadFull(c.r, c.buf[start:])
		c.buf = c.buf[:start+n]
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			c.eof = true
			return
		}
		if err != nil {
			c.err = err
			return
		}
	}
}

// Next returns the next chunk, or io.EOF when the stream is exhausted.
func (c *Chunker) Next() (Chunk, error) {
	if c.err != nil {
		return Chunk{}, c.err
	}
	if len(c.buf) < MaxChunkSize && !c.eof {
		c.fill()
		if c.err != nil {
			return Chunk{}, c.err
		}
	}
	if len(c.buf) == 0 {
		return Chunk{}, io.EOF
	}
	l := cut(c.buf)
	ch := Chunk{Offset: c.off, Length: uint32(l)}
	c.buf = c.buf[l:]
	c.off += uint64(l)
	// Compact: copy the retained tail to the front so cap doesn't grow
	// unbounded. Cheap relative to the inflate we already paid for.
	if len(c.buf) > 0 {
		rest := make([]byte, len(c.buf), 2*MaxChunkSize)
		copy(rest, c.buf)
		c.buf = rest
	} else {
		c.buf = c.buf[:0]
	}
	return ch, nil
}
