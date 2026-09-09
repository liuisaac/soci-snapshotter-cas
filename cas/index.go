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

package cas

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"sort"

	"github.com/opencontainers/go-digest"
	"golang.org/x/sys/unix"
)

// Chunk index binary format, version 1. All integers little-endian.
//
//	header   (160 B)  see headerLayout below
//	chunks   (48 B each) Chunk records, in first-seen order
//	segments (24 B each) Segment records, sorted by UOff, non-overlapping
//	profile  (variable) ASCII description of the chunking profile
//	trailer  (32 B)   SHA-256 over every preceding byte
//
// The format is deliberately fixed-width so the two hot tables can be read
// straight out of an mmap'd file with a binary search and no allocation. It
// carries the compressed layer digest and the zTOC digest it was built against
// so an attachment to the wrong layer is rejected before any byte is served.
const (
	indexMagic   = "SOCICHNK"
	indexVersion = 1

	headerSize  = 160
	chunkSize   = 48
	segmentSize = 24
	trailerSize = sha256.Size

	hdrOffMagic       = 0
	hdrOffVersion     = 8
	hdrOffHeaderSize  = 12
	hdrOffFlags       = 16
	hdrOffChunkCount  = 24
	hdrOffSegCount    = 32
	hdrOffChunksOff   = 40
	hdrOffSegsOff     = 48
	hdrOffPayload     = 56
	hdrOffLayerDigest = 64
	hdrOffZtocDigest  = 96
	hdrOffProfileOff  = 128
	hdrOffProfileLen  = 136
	// bytes 144..160 reserved
)

// Chunk flag bits.
const (
	// ChunkWholeFile marks a chunk that is exactly one regular file's payload.
	ChunkWholeFile uint32 = 1 << iota
	// ChunkPacked marks a chunk cut from the packed stream of small files.
	ChunkPacked
	// ChunkCDC marks a chunk cut by FastCDC inside a large file.
	ChunkCDC
	// ChunkMeta marks a chunk of non-payload tar bytes (headers, padding,
	// PAX records, trailer). These are indexed so that the index covers the
	// whole archive: the reader verifies file attributes by reading tar
	// headers, and a span whose per-layer copy has been released must still
	// be able to serve them. They are kept out of payload chunks so payload
	// identity stays independent of header metadata such as mtime.
	ChunkMeta
)

// Chunk is one content-addressed object.
type Chunk struct {
	Digest [sha256.Size]byte
	Size   uint32
	Flags  uint32
	// FirstSeg is the index of the first segment of the chunk's first
	// occurrence. Segments of one occurrence appear in increasing COff order
	// but may be interleaved with other chunks' segments (a meta chunk holds
	// the headers of many consecutive files), so ChunkSegments walks forward
	// from here collecting the continuation.
	FirstSeg uint32
}

// Hex returns the lower-case hex digest.
func (c Chunk) Hex() string { return hex.EncodeToString(c.Digest[:]) }

// Segment maps a run of uncompressed tar bytes to a range inside a chunk.
//
// [UOff, UOff+Len) in the uncompressed tar is [COff, COff+Len) in chunk
// Chunk. Segments never cross a file boundary; a packed chunk therefore has
// one segment per small file it contains, and a CDC'd file has one segment
// per chunk.
type Segment struct {
	UOff  uint64
	Len   uint32
	Chunk uint32
	COff  uint32
}

// End is the exclusive end of the segment in uncompressed tar offsets.
func (s Segment) End() uint64 { return s.UOff + uint64(s.Len) }

// Manifest is the in-memory form of a chunk index, produced by the builder and
// consumed by Marshal.
type Manifest struct {
	LayerDigest  digest.Digest
	ZtocDigest   digest.Digest
	Profile      string
	PayloadBytes uint64
	Chunks       []Chunk
	Segments     []Segment
}

func rawSHA256(d digest.Digest) ([sha256.Size]byte, error) {
	var out [sha256.Size]byte
	if d == "" {
		return out, nil
	}
	if d.Algorithm() != digest.SHA256 {
		return out, fmt.Errorf("cas: only sha256 digests are supported, got %s", d.Algorithm())
	}
	b, err := hex.DecodeString(d.Encoded())
	if err != nil || len(b) != sha256.Size {
		return out, fmt.Errorf("cas: bad digest %q", d)
	}
	copy(out[:], b)
	return out, nil
}

func fromRawSHA256(raw []byte) digest.Digest {
	if bytes.Equal(raw, make([]byte, sha256.Size)) {
		return ""
	}
	return digest.NewDigestFromEncoded(digest.SHA256, hex.EncodeToString(raw))
}

// Marshal serialises a manifest. Segments are sorted by offset and validated
// to be non-overlapping and to reference existing chunks.
func Marshal(m *Manifest) ([]byte, error) {
	segs := make([]Segment, len(m.Segments))
	copy(segs, m.Segments)
	sort.Slice(segs, func(i, j int) bool { return segs[i].UOff < segs[j].UOff })
	for i, s := range segs {
		if int(s.Chunk) >= len(m.Chunks) {
			return nil, fmt.Errorf("cas: segment %d references chunk %d of %d", i, s.Chunk, len(m.Chunks))
		}
		if uint64(s.COff)+uint64(s.Len) > uint64(m.Chunks[s.Chunk].Size) {
			return nil, fmt.Errorf("cas: segment %d exceeds chunk %d", i, s.Chunk)
		}
		if i > 0 && s.UOff < segs[i-1].End() {
			return nil, fmt.Errorf("cas: segments %d and %d overlap", i-1, i)
		}
	}
	ld, err := rawSHA256(m.LayerDigest)
	if err != nil {
		return nil, err
	}
	zd, err := rawSHA256(m.ZtocDigest)
	if err != nil {
		return nil, err
	}

	chunksOff := uint64(headerSize)
	segsOff := chunksOff + uint64(len(m.Chunks))*chunkSize
	profOff := segsOff + uint64(len(segs))*segmentSize
	total := profOff + uint64(len(m.Profile)) + trailerSize

	buf := make([]byte, total)
	le := binary.LittleEndian
	copy(buf[hdrOffMagic:], indexMagic)
	le.PutUint32(buf[hdrOffVersion:], indexVersion)
	le.PutUint32(buf[hdrOffHeaderSize:], headerSize)
	le.PutUint64(buf[hdrOffFlags:], 0)
	le.PutUint64(buf[hdrOffChunkCount:], uint64(len(m.Chunks)))
	le.PutUint64(buf[hdrOffSegCount:], uint64(len(segs)))
	le.PutUint64(buf[hdrOffChunksOff:], chunksOff)
	le.PutUint64(buf[hdrOffSegsOff:], segsOff)
	le.PutUint64(buf[hdrOffPayload:], m.PayloadBytes)
	copy(buf[hdrOffLayerDigest:], ld[:])
	copy(buf[hdrOffZtocDigest:], zd[:])
	le.PutUint64(buf[hdrOffProfileOff:], profOff)
	le.PutUint64(buf[hdrOffProfileLen:], uint64(len(m.Profile)))

	// FirstSeg refers to positions in the sorted segment table.
	firstSeg := make([]uint32, len(m.Chunks))
	seen := make([]bool, len(m.Chunks))
	for i, s := range segs {
		if !seen[s.Chunk] {
			seen[s.Chunk] = true
			firstSeg[s.Chunk] = uint32(i)
		}
	}
	p := chunksOff
	for i, c := range m.Chunks {
		copy(buf[p:], c.Digest[:])
		le.PutUint32(buf[p+32:], c.Size)
		le.PutUint32(buf[p+36:], c.Flags)
		le.PutUint32(buf[p+40:], firstSeg[i])
		p += chunkSize
	}
	for _, s := range segs {
		le.PutUint64(buf[p:], s.UOff)
		le.PutUint32(buf[p+8:], s.Len)
		le.PutUint32(buf[p+12:], s.Chunk)
		le.PutUint32(buf[p+16:], s.COff)
		p += segmentSize
	}
	copy(buf[profOff:], m.Profile)
	sum := sha256.Sum256(buf[:total-trailerSize])
	copy(buf[total-trailerSize:], sum[:])
	return buf, nil
}

// Index is a parsed chunk index. It never copies the two tables: they are
// decoded on access straight from the backing bytes, which may be an mmap.
type Index struct {
	data      []byte
	mapped    bool
	chunksOff uint64
	segsOff   uint64
	nChunks   uint64
	nSegs     uint64
	payload   uint64
	layer     digest.Digest
	ztoc      digest.Digest
	profile   string
}

// Header is the bound-checking subset of an index, readable without the
// tables. Used by the build side to test whether an existing artifact still
// matches a zTOC.
type Header struct {
	LayerDigest  digest.Digest
	ZtocDigest   digest.Digest
	Profile      string
	ChunkCount   uint64
	SegmentCount uint64
	PayloadBytes uint64
}

// ParseHeader validates the fixed header (not the checksum) and returns it.
func ParseHeader(b []byte) (*Header, error) {
	if len(b) < headerSize || string(b[hdrOffMagic:hdrOffMagic+8]) != indexMagic {
		return nil, fmt.Errorf("%w: bad magic", ErrCorruptIndex)
	}
	le := binary.LittleEndian
	if v := le.Uint32(b[hdrOffVersion:]); v != indexVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptIndex, v)
	}
	if hs := le.Uint32(b[hdrOffHeaderSize:]); hs != headerSize {
		return nil, fmt.Errorf("%w: header size %d", ErrCorruptIndex, hs)
	}
	h := &Header{
		LayerDigest:  fromRawSHA256(b[hdrOffLayerDigest : hdrOffLayerDigest+32]),
		ZtocDigest:   fromRawSHA256(b[hdrOffZtocDigest : hdrOffZtocDigest+32]),
		ChunkCount:   le.Uint64(b[hdrOffChunkCount:]),
		SegmentCount: le.Uint64(b[hdrOffSegCount:]),
		PayloadBytes: le.Uint64(b[hdrOffPayload:]),
	}
	po, pl := le.Uint64(b[hdrOffProfileOff:]), le.Uint64(b[hdrOffProfileLen:])
	if po+pl <= uint64(len(b)) && pl < 4096 {
		h.Profile = string(b[po : po+pl])
	}
	return h, nil
}

// Parse validates a complete serialised index (layout and checksum) and
// returns an Index backed by b. b must not be modified afterwards.
func Parse(b []byte) (*Index, error) {
	h, err := ParseHeader(b)
	if err != nil {
		return nil, err
	}
	n := uint64(len(b))
	if n < headerSize+trailerSize {
		return nil, fmt.Errorf("%w: truncated", ErrCorruptIndex)
	}
	want := b[n-trailerSize:]
	got := sha256.Sum256(b[:n-trailerSize])
	if !bytes.Equal(want, got[:]) {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorruptIndex)
	}
	le := binary.LittleEndian
	ix := &Index{
		data:      b,
		chunksOff: le.Uint64(b[hdrOffChunksOff:]),
		segsOff:   le.Uint64(b[hdrOffSegsOff:]),
		nChunks:   h.ChunkCount,
		nSegs:     h.SegmentCount,
		payload:   h.PayloadBytes,
		layer:     h.LayerDigest,
		ztoc:      h.ZtocDigest,
		profile:   h.Profile,
	}
	if ix.chunksOff+ix.nChunks*chunkSize > n || ix.segsOff+ix.nSegs*segmentSize > n {
		return nil, fmt.Errorf("%w: tables exceed file", ErrCorruptIndex)
	}
	// Tables are trusted after the checksum, but a malformed producer must not
	// be able to make Lookup misbehave: verify ordering and chunk references.
	var prevEnd uint64
	for i := uint64(0); i < ix.nSegs; i++ {
		s := ix.Segment(i)
		if s.UOff < prevEnd || uint64(s.Chunk) >= ix.nChunks {
			return nil, fmt.Errorf("%w: bad segment %d", ErrCorruptIndex, i)
		}
		if uint64(s.COff)+uint64(s.Len) > uint64(ix.Chunk(uint64(s.Chunk)).Size) {
			return nil, fmt.Errorf("%w: segment %d exceeds chunk", ErrCorruptIndex, i)
		}
		prevEnd = s.End()
	}
	for i := uint64(0); i < ix.nChunks; i++ {
		c := ix.Chunk(i)
		if uint64(c.FirstSeg) >= ix.nSegs || ix.Segment(uint64(c.FirstSeg)).Chunk != uint32(i) {
			return nil, fmt.Errorf("%w: chunk %d first segment", ErrCorruptIndex, i)
		}
	}
	return ix, nil
}

// OpenFile mmaps and validates an index file. The mapping is read-only and
// lives in the page cache, not the Go heap; Close unmaps it.
func OpenFile(path string) (*Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() == 0 {
		return nil, fmt.Errorf("%w: empty file", ErrCorruptIndex)
	}
	b, err := unix.Mmap(int(f.Fd()), 0, int(st.Size()), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("cas: mmap index: %w", err)
	}
	ix, err := Parse(b)
	if err != nil {
		unix.Munmap(b)
		return nil, err
	}
	ix.mapped = true
	return ix, nil
}

// Close releases the mapping, if any.
func (ix *Index) Close() error {
	if ix.mapped && ix.data != nil {
		err := unix.Munmap(ix.data)
		ix.data = nil
		ix.mapped = false
		return err
	}
	ix.data = nil
	return nil
}

// LayerDigest is the compressed layer this index was built from.
func (ix *Index) LayerDigest() digest.Digest { return ix.layer }

// ZtocDigest is the zTOC whose offsets this index is expressed in.
func (ix *Index) ZtocDigest() digest.Digest { return ix.ztoc }

// Profile describes the chunking parameters used at build time.
func (ix *Index) Profile() string { return ix.profile }

// PayloadBytes is the number of regular-file payload bytes indexed.
func (ix *Index) PayloadBytes() uint64 { return ix.payload }

// NumChunks is the number of distinct chunks.
func (ix *Index) NumChunks() uint64 { return ix.nChunks }

// NumSegments is the number of segments.
func (ix *Index) NumSegments() uint64 { return ix.nSegs }

// Chunk decodes chunk i.
func (ix *Index) Chunk(i uint64) Chunk {
	p := ix.chunksOff + i*chunkSize
	var c Chunk
	copy(c.Digest[:], ix.data[p:p+32])
	c.Size = binary.LittleEndian.Uint32(ix.data[p+32:])
	c.Flags = binary.LittleEndian.Uint32(ix.data[p+36:])
	c.FirstSeg = binary.LittleEndian.Uint32(ix.data[p+40:])
	return c
}

// Segment decodes segment i.
func (ix *Index) Segment(i uint64) Segment {
	p := ix.segsOff + i*segmentSize
	le := binary.LittleEndian
	return Segment{
		UOff:  le.Uint64(ix.data[p:]),
		Len:   le.Uint32(ix.data[p+8:]),
		Chunk: le.Uint32(ix.data[p+12:]),
		COff:  le.Uint32(ix.data[p+16:]),
	}
}

// firstSegmentAtOrAfter returns the index of the first segment whose end is
// greater than off, i.e. the first segment that could overlap [off, ...).
func (ix *Index) firstSegmentEndingAfter(off uint64) uint64 {
	lo, hi := uint64(0), ix.nSegs
	for lo < hi {
		mid := (lo + hi) / 2
		if ix.Segment(mid).End() <= off {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// Lookup appends to out the segments overlapping [start, end), in offset
// order, and reports whether they cover the range without gaps. Callers
// reuse out across calls to avoid allocation on the read path.
func (ix *Index) Lookup(start, end uint64, out []Segment) ([]Segment, bool) {
	if end <= start {
		return out, true
	}
	covered := true
	next := start
	for i := ix.firstSegmentEndingAfter(start); i < ix.nSegs; i++ {
		s := ix.Segment(i)
		if s.UOff >= end {
			break
		}
		if s.UOff > next {
			covered = false
		}
		out = append(out, s)
		next = s.End()
	}
	if next < end {
		covered = false
	}
	return out, covered
}

// ChunksOverlapping calls fn once for every distinct chunk that has at least
// one segment overlapping [start, end). Iteration stops if fn returns false.
func (ix *Index) ChunksOverlapping(start, end uint64, fn func(id uint32, c Chunk) bool) {
	var last uint32
	seen := false
	for i := ix.firstSegmentEndingAfter(start); i < ix.nSegs; i++ {
		s := ix.Segment(i)
		if s.UOff >= end {
			return
		}
		if seen && s.Chunk == last {
			continue
		}
		seen, last = true, s.Chunk
		if !fn(s.Chunk, ix.Chunk(uint64(s.Chunk))) {
			return
		}
	}
}

// Range returns the half-open index range [first, last) of segments
// overlapping [start, end) in uncompressed tar offsets, and whether those
// segments cover the range without gaps.
func (ix *Index) Range(start, end uint64) (first, last uint64, covered bool) {
	if end <= start {
		return 0, 0, true
	}
	first = ix.firstSegmentEndingAfter(start)
	last = first
	covered = true
	next := start
	for ; last < ix.nSegs; last++ {
		s := ix.Segment(last)
		if s.UOff >= end {
			break
		}
		if s.UOff > next {
			covered = false
		}
		next = s.End()
	}
	if next < end {
		covered = false
	}
	return first, last, covered
}

// ChunkSegments returns the segments of chunk id's first occurrence, in
// chunk-offset order, appended to out. Together they cover [0, Size) of the
// chunk and give the tar byte ranges needed to reassemble it. The walk starts
// at FirstSeg and skips segments of other chunks interleaved with it; it stops
// as soon as the chunk is covered, so it is O(distance between the chunk's
// first and last segment).
func (ix *Index) ChunkSegments(id uint32, out []Segment) []Segment {
	c := ix.Chunk(uint64(id))
	var next uint32
	for i := uint64(c.FirstSeg); i < ix.nSegs && next < c.Size; i++ {
		s := ix.Segment(i)
		if s.Chunk != id || s.COff != next {
			continue
		}
		out = append(out, s)
		next += s.Len
	}
	return out
}
