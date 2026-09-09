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
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/opencontainers/go-digest"
	"golang.org/x/sys/unix"
)

// Chunk index binary format, version 2. All integers little-endian.
//
//	header   (192 B)  see hdrOff* below
//	chunks   (48 B each) Chunk records, in first-seen order
//	segments (24 B each) Segment records, sorted by UOff, non-overlapping,
//	                     covering every byte of the uncompressed archive
//	blocks   (24 B each) deflate block boundaries of the compressed layer
//	meta     (variable)  non-payload tar bytes (headers, padding, trailer);
//	                     gzip-compressed in the artifact form, raw in the
//	                     runtime form (see Expand)
//	profile  (variable)  ASCII description of the chunking profile
//	trailer  (32 B)      SHA-256 over every preceding byte
//
// Why each table exists:
//
//   - chunks/segments map any uncompressed tar range to content-addressed
//     chunks, so a read can be served from the node-global store.
//   - meta carries the bytes between payloads. The FUSE reader verifies file
//     attributes on first open by reading the tar header, and headers change
//     on nearly every rebuild (mtimes), so they cannot be shared content.
//     Carrying them in the artifact makes every header read free of network
//     and keeps header changes from poisoning payload identity.
//   - blocks let the runtime fetch and inflate a single deflate block
//     (~50 KiB uncompressed) instead of a 4 MiB span: a block boundary is a
//     zTOC checkpoint without its 32 KiB window, and the window is rebuilt
//     from resident chunks and meta bytes at runtime. This is what turns
//     chunk-level reuse into registry-byte savings when a span has any
//     changed byte in it.
//
// The format is fixed-width so the hot tables can be read straight out of an
// mmap'd file with a binary search and no allocation.
const (
	indexMagic   = "SOCICHNK"
	indexVersion = 2

	headerSize  = 192
	chunkSize   = 48
	segmentSize = 24
	blockSize   = 24
	trailerSize = sha256.Size

	hdrOffMagic        = 0
	hdrOffVersion      = 8
	hdrOffHeaderSize   = 12
	hdrOffFlags        = 16
	hdrOffChunkCount   = 24
	hdrOffSegCount     = 32
	hdrOffChunksOff    = 40
	hdrOffSegsOff      = 48
	hdrOffPayload      = 56
	hdrOffLayerDigest  = 64
	hdrOffZtocDigest   = 96
	hdrOffProfileOff   = 128
	hdrOffProfileLen   = 136
	hdrOffBlockCount   = 144
	hdrOffBlocksOff    = 152
	hdrOffMetaOff      = 160
	hdrOffMetaLen      = 168 // expanded length
	hdrOffCompressed   = 176 // compressed layer size
	hdrOffUncompressed = 184 // uncompressed archive size

	// FlagMetaCompressed marks the artifact form: the meta section is gzip'd
	// and must be expanded (Expand) before the index can be opened.
	FlagMetaCompressed uint64 = 1 << 0
	// FlagLayerUncompressed marks a layer stored as a plain tar: compressed
	// and uncompressed offsets coincide and the block table is empty.
	FlagLayerUncompressed uint64 = 1 << 1

	// MetaChunk is the Segment.Chunk value of a segment served from the meta
	// section; its COff is then an offset into that section.
	MetaChunk = ^uint32(0)

	// maxMetaSegment bounds one meta segment so Len fits comfortably.
	maxMetaSegment = 1 << 20
)

// Chunk flag bits.
const (
	// ChunkWholeFile marks a chunk that is exactly one regular file's payload.
	ChunkWholeFile uint32 = 1 << iota
	// ChunkPacked marks a chunk cut from the packed stream of small files.
	ChunkPacked
	// ChunkCDC marks a chunk cut by FastCDC inside a large file.
	ChunkCDC
)

// Chunk is one content-addressed object.
type Chunk struct {
	Digest [sha256.Size]byte
	Size   uint32
	Flags  uint32
	// FirstSeg is the index of the first segment of the chunk's first
	// occurrence. Segments of one occurrence appear in increasing COff order
	// but may be interleaved with other chunks' segments, so ChunkSegments
	// walks forward from here collecting the continuation.
	FirstSeg uint32
}

// Hex returns the lower-case hex digest.
func (c Chunk) Hex() string { return hex.EncodeToString(c.Digest[:]) }

// Segment maps a run of uncompressed tar bytes to a range inside a chunk, or
// (Chunk == MetaChunk) to a range of the meta section.
type Segment struct {
	UOff  uint64
	Len   uint32
	Chunk uint32
	COff  uint32
}

// End is the exclusive end of the segment in uncompressed tar offsets.
func (s Segment) End() uint64 { return s.UOff + uint64(s.Len) }

// IsMeta reports whether the segment is served from the meta section.
func (s Segment) IsMeta() bool { return s.Chunk == MetaChunk }

// Block is a deflate block boundary: the block starting at uncompressed
// offset Out begins at compressed byte In, with Bits (0-7) of it in byte
// In-1.
type Block struct {
	In   uint64
	Out  uint64
	Bits uint8
}

// CompStart is the first compressed byte to fetch for this block.
func (b Block) CompStart() uint64 {
	if b.Bits != 0 {
		return b.In - 1
	}
	return b.In
}

// Manifest is the in-memory form of a chunk index, produced by the builder
// and consumed by Marshal.
type Manifest struct {
	LayerDigest       digest.Digest
	ZtocDigest        digest.Digest
	Profile           string
	PayloadBytes      uint64
	CompressedSize    uint64
	UncompressedSize  uint64
	LayerUncompressed bool
	Chunks            []Chunk
	Segments          []Segment
	Blocks            []Block
	Meta              []byte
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

// Marshal serialises a manifest. With compressMeta the meta section is
// gzip'd (artifact form, for the registry); otherwise it is raw (runtime
// form, ready for OpenFile).
func Marshal(m *Manifest, compressMeta bool) ([]byte, error) {
	segs := make([]Segment, len(m.Segments))
	copy(segs, m.Segments)
	sort.Slice(segs, func(i, j int) bool { return segs[i].UOff < segs[j].UOff })
	for i, s := range segs {
		if s.IsMeta() {
			if uint64(s.COff)+uint64(s.Len) > uint64(len(m.Meta)) {
				return nil, fmt.Errorf("cas: meta segment %d exceeds meta section", i)
			}
		} else {
			if int(s.Chunk) >= len(m.Chunks) {
				return nil, fmt.Errorf("cas: segment %d references chunk %d of %d", i, s.Chunk, len(m.Chunks))
			}
			if uint64(s.COff)+uint64(s.Len) > uint64(m.Chunks[s.Chunk].Size) {
				return nil, fmt.Errorf("cas: segment %d exceeds chunk %d", i, s.Chunk)
			}
		}
		if i > 0 && s.UOff < segs[i-1].End() {
			return nil, fmt.Errorf("cas: segments %d and %d overlap", i-1, i)
		}
	}
	for i := 1; i < len(m.Blocks); i++ {
		if m.Blocks[i].Out < m.Blocks[i-1].Out || m.Blocks[i].In < m.Blocks[i-1].In {
			return nil, fmt.Errorf("cas: blocks not monotonic at %d", i)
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
	meta := m.Meta
	var flags uint64
	if m.LayerUncompressed {
		flags |= FlagLayerUncompressed
	}
	if compressMeta && len(meta) > 0 {
		var gz bytes.Buffer
		w, _ := gzip.NewWriterLevel(&gz, gzip.BestCompression)
		if _, err := w.Write(meta); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		meta = gz.Bytes()
		flags |= FlagMetaCompressed
	}

	chunksOff := uint64(headerSize)
	segsOff := chunksOff + uint64(len(m.Chunks))*chunkSize
	blocksOff := segsOff + uint64(len(segs))*segmentSize
	metaOff := blocksOff + uint64(len(m.Blocks))*blockSize
	profOff := metaOff + uint64(len(meta))
	total := profOff + uint64(len(m.Profile)) + trailerSize

	buf := make([]byte, total)
	le := binary.LittleEndian
	copy(buf[hdrOffMagic:], indexMagic)
	le.PutUint32(buf[hdrOffVersion:], indexVersion)
	le.PutUint32(buf[hdrOffHeaderSize:], headerSize)
	le.PutUint64(buf[hdrOffFlags:], flags)
	le.PutUint64(buf[hdrOffChunkCount:], uint64(len(m.Chunks)))
	le.PutUint64(buf[hdrOffSegCount:], uint64(len(segs)))
	le.PutUint64(buf[hdrOffChunksOff:], chunksOff)
	le.PutUint64(buf[hdrOffSegsOff:], segsOff)
	le.PutUint64(buf[hdrOffPayload:], m.PayloadBytes)
	copy(buf[hdrOffLayerDigest:], ld[:])
	copy(buf[hdrOffZtocDigest:], zd[:])
	le.PutUint64(buf[hdrOffProfileOff:], profOff)
	le.PutUint64(buf[hdrOffProfileLen:], uint64(len(m.Profile)))
	le.PutUint64(buf[hdrOffBlockCount:], uint64(len(m.Blocks)))
	le.PutUint64(buf[hdrOffBlocksOff:], blocksOff)
	le.PutUint64(buf[hdrOffMetaOff:], metaOff)
	le.PutUint64(buf[hdrOffMetaLen:], uint64(len(m.Meta)))
	le.PutUint64(buf[hdrOffCompressed:], m.CompressedSize)
	le.PutUint64(buf[hdrOffUncompressed:], m.UncompressedSize)

	firstSeg := make([]uint32, len(m.Chunks))
	seen := make([]bool, len(m.Chunks))
	for i, s := range segs {
		if !s.IsMeta() && !seen[s.Chunk] {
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
	for _, b := range m.Blocks {
		le.PutUint64(buf[p:], b.In)
		le.PutUint64(buf[p+8:], b.Out)
		le.PutUint32(buf[p+16:], uint32(b.Bits))
		p += blockSize
	}
	copy(buf[metaOff:], meta)
	copy(buf[profOff:], m.Profile)
	sum := sha256.Sum256(buf[:total-trailerSize])
	copy(buf[total-trailerSize:], sum[:])
	return buf, nil
}

// Expand converts an artifact-form index (compressed meta) into the runtime
// form accepted by Parse and OpenFile. It verifies the artifact checksum
// first. An index that is already in runtime form is returned as is.
func Expand(artifact []byte) ([]byte, error) {
	h, err := ParseHeader(artifact)
	if err != nil {
		return nil, err
	}
	if err := verifyTrailer(artifact); err != nil {
		return nil, err
	}
	if h.flags&FlagMetaCompressed == 0 {
		return artifact, nil
	}
	le := binary.LittleEndian
	metaOff := le.Uint64(artifact[hdrOffMetaOff:])
	profOff := le.Uint64(artifact[hdrOffProfileOff:])
	metaLen := le.Uint64(artifact[hdrOffMetaLen:])
	if metaOff > profOff || profOff > uint64(len(artifact)) {
		return nil, fmt.Errorf("%w: meta section bounds", ErrCorruptIndex)
	}
	gr, err := gzip.NewReader(bytes.NewReader(artifact[metaOff:profOff]))
	if err != nil {
		return nil, fmt.Errorf("%w: meta: %v", ErrCorruptIndex, err)
	}
	meta := make([]byte, metaLen)
	if _, err := io.ReadFull(gr, meta); err != nil {
		return nil, fmt.Errorf("%w: meta: %v", ErrCorruptIndex, err)
	}
	tail := artifact[profOff : uint64(len(artifact))-trailerSize] // profile
	out := make([]byte, 0, metaOff+metaLen+uint64(len(tail))+trailerSize)
	out = append(out, artifact[:metaOff]...)
	out = append(out, meta...)
	out = append(out, tail...)
	le.PutUint64(out[hdrOffFlags:], h.flags&^FlagMetaCompressed)
	le.PutUint64(out[hdrOffProfileOff:], metaOff+metaLen)
	sum := sha256.Sum256(out)
	out = append(out, sum[:]...)
	return out, nil
}

func verifyTrailer(b []byte) error {
	n := uint64(len(b))
	if n < headerSize+trailerSize {
		return fmt.Errorf("%w: truncated", ErrCorruptIndex)
	}
	want := b[n-trailerSize:]
	got := sha256.Sum256(b[:n-trailerSize])
	if !bytes.Equal(want, got[:]) {
		return fmt.Errorf("%w: checksum mismatch", ErrCorruptIndex)
	}
	return nil
}

// Index is a parsed chunk index in runtime form. It never copies the tables:
// they are decoded on access straight from the backing bytes, which may be an
// mmap.
type Index struct {
	data      []byte
	mapped    bool
	flags     uint64
	chunksOff uint64
	segsOff   uint64
	blocksOff uint64
	metaOff   uint64
	nChunks   uint64
	nSegs     uint64
	nBlocks   uint64
	metaLen   uint64
	payload   uint64
	compSize  uint64
	uncompSz  uint64
	layer     digest.Digest
	ztoc      digest.Digest
	profile   string
}

// Header is the bound-checking subset of an index, readable without the
// tables.
type Header struct {
	LayerDigest      digest.Digest
	ZtocDigest       digest.Digest
	Profile          string
	ChunkCount       uint64
	SegmentCount     uint64
	BlockCount       uint64
	PayloadBytes     uint64
	MetaBytes        uint64
	CompressedSize   uint64
	UncompressedSize uint64
	flags            uint64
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
		LayerDigest:      fromRawSHA256(b[hdrOffLayerDigest : hdrOffLayerDigest+32]),
		ZtocDigest:       fromRawSHA256(b[hdrOffZtocDigest : hdrOffZtocDigest+32]),
		ChunkCount:       le.Uint64(b[hdrOffChunkCount:]),
		SegmentCount:     le.Uint64(b[hdrOffSegCount:]),
		BlockCount:       le.Uint64(b[hdrOffBlockCount:]),
		PayloadBytes:     le.Uint64(b[hdrOffPayload:]),
		MetaBytes:        le.Uint64(b[hdrOffMetaLen:]),
		CompressedSize:   le.Uint64(b[hdrOffCompressed:]),
		UncompressedSize: le.Uint64(b[hdrOffUncompressed:]),
		flags:            le.Uint64(b[hdrOffFlags:]),
	}
	po, pl := le.Uint64(b[hdrOffProfileOff:]), le.Uint64(b[hdrOffProfileLen:])
	if po+pl <= uint64(len(b)) && pl < 4096 {
		h.Profile = string(b[po : po+pl])
	}
	return h, nil
}

// Parse validates a complete runtime-form index (layout and checksum) and
// returns an Index backed by b. b must not be modified afterwards.
func Parse(b []byte) (*Index, error) {
	h, err := ParseHeader(b)
	if err != nil {
		return nil, err
	}
	if h.flags&FlagMetaCompressed != 0 {
		return nil, fmt.Errorf("%w: artifact form; call Expand first", ErrCorruptIndex)
	}
	if err := verifyTrailer(b); err != nil {
		return nil, err
	}
	n := uint64(len(b))
	le := binary.LittleEndian
	ix := &Index{
		data:      b,
		flags:     h.flags,
		chunksOff: le.Uint64(b[hdrOffChunksOff:]),
		segsOff:   le.Uint64(b[hdrOffSegsOff:]),
		blocksOff: le.Uint64(b[hdrOffBlocksOff:]),
		metaOff:   le.Uint64(b[hdrOffMetaOff:]),
		nChunks:   h.ChunkCount,
		nSegs:     h.SegmentCount,
		nBlocks:   h.BlockCount,
		metaLen:   h.MetaBytes,
		payload:   h.PayloadBytes,
		compSize:  h.CompressedSize,
		uncompSz:  h.UncompressedSize,
		layer:     h.LayerDigest,
		ztoc:      h.ZtocDigest,
		profile:   h.Profile,
	}
	if ix.chunksOff+ix.nChunks*chunkSize > n || ix.segsOff+ix.nSegs*segmentSize > n ||
		ix.blocksOff+ix.nBlocks*blockSize > n || ix.metaOff+ix.metaLen > n {
		return nil, fmt.Errorf("%w: tables exceed file", ErrCorruptIndex)
	}
	// Tables are trusted after the checksum, but a malformed producer must
	// not be able to make lookups misbehave.
	var prevEnd uint64
	for i := uint64(0); i < ix.nSegs; i++ {
		s := ix.Segment(i)
		if s.UOff < prevEnd {
			return nil, fmt.Errorf("%w: bad segment %d", ErrCorruptIndex, i)
		}
		if s.IsMeta() {
			if uint64(s.COff)+uint64(s.Len) > ix.metaLen {
				return nil, fmt.Errorf("%w: meta segment %d exceeds meta", ErrCorruptIndex, i)
			}
		} else {
			if uint64(s.Chunk) >= ix.nChunks {
				return nil, fmt.Errorf("%w: bad segment %d", ErrCorruptIndex, i)
			}
			if uint64(s.COff)+uint64(s.Len) > uint64(ix.Chunk(uint64(s.Chunk)).Size) {
				return nil, fmt.Errorf("%w: segment %d exceeds chunk", ErrCorruptIndex, i)
			}
		}
		prevEnd = s.End()
	}
	for i := uint64(0); i < ix.nChunks; i++ {
		c := ix.Chunk(i)
		if uint64(c.FirstSeg) >= ix.nSegs || ix.Segment(uint64(c.FirstSeg)).Chunk != uint32(i) {
			return nil, fmt.Errorf("%w: chunk %d first segment", ErrCorruptIndex, i)
		}
	}
	for i := uint64(1); i < ix.nBlocks; i++ {
		if ix.Block(i).Out < ix.Block(i-1).Out || ix.Block(i).In < ix.Block(i-1).In {
			return nil, fmt.Errorf("%w: blocks not monotonic", ErrCorruptIndex)
		}
	}
	return ix, nil
}

// OpenFile mmaps and validates a runtime-form index file. The mapping is
// read-only and lives in the page cache, not the Go heap; Close unmaps it.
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

// MetaBytes is the size of the meta section.
func (ix *Index) MetaBytes() uint64 { return ix.metaLen }

// CompressedSize is the size of the compressed layer.
func (ix *Index) CompressedSize() uint64 { return ix.compSize }

// UncompressedSize is the size of the uncompressed archive.
func (ix *Index) UncompressedSize() uint64 { return ix.uncompSz }

// LayerUncompressed reports whether the layer is a plain tar.
func (ix *Index) LayerUncompressed() bool { return ix.flags&FlagLayerUncompressed != 0 }

// NumChunks is the number of distinct chunks.
func (ix *Index) NumChunks() uint64 { return ix.nChunks }

// NumSegments is the number of segments.
func (ix *Index) NumSegments() uint64 { return ix.nSegs }

// NumBlocks is the number of deflate block boundaries.
func (ix *Index) NumBlocks() uint64 { return ix.nBlocks }

// Chunk decodes chunk i.
func (ix *Index) Chunk(i uint64) Chunk {
	p := ix.chunksOff + i*chunkSize
	var c Chunk
	copy(c.Digest[:], ix.data[p:p+32])
	le := binary.LittleEndian
	c.Size = le.Uint32(ix.data[p+32:])
	c.Flags = le.Uint32(ix.data[p+36:])
	c.FirstSeg = le.Uint32(ix.data[p+40:])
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

// Block decodes block boundary i.
func (ix *Index) Block(i uint64) Block {
	p := ix.blocksOff + i*blockSize
	le := binary.LittleEndian
	return Block{In: le.Uint64(ix.data[p:]), Out: le.Uint64(ix.data[p+8:]), Bits: uint8(le.Uint32(ix.data[p+16:]))}
}

// Meta returns n bytes of the meta section at off. The slice aliases the
// backing bytes and must not be modified.
func (ix *Index) Meta(off uint32, n uint32) []byte {
	p := ix.metaOff + uint64(off)
	return ix.data[p : p+uint64(n)]
}

// BlockContaining returns the index of the block whose uncompressed range
// contains uoff. ok is false if the index has no block table.
func (ix *Index) BlockContaining(uoff uint64) (idx uint64, ok bool) {
	if ix.nBlocks == 0 {
		return 0, false
	}
	lo, hi := uint64(0), ix.nBlocks
	for lo < hi {
		mid := (lo + hi) / 2
		if ix.Block(mid).Out <= uoff {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0, true // before the first boundary: gzip header region maps to block 0
	}
	return lo - 1, true
}

// BlockRange returns the compressed byte range [cs, ce) and uncompressed
// range [us, ue) covered by blocks [first, last] inclusive.
func (ix *Index) BlockRange(first, last uint64) (cs, ce, us, ue uint64) {
	b := ix.Block(first)
	cs, us = b.CompStart(), b.Out
	if last+1 < ix.nBlocks {
		n := ix.Block(last + 1)
		ce, ue = n.In, n.Out
	} else {
		ce, ue = ix.compSize, ix.uncompSz
	}
	return cs, ce, us, ue
}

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
// order, and reports whether they cover the range without gaps.
func (ix *Index) Lookup(start, end uint64, out []Segment) ([]Segment, bool) {
	first, last, covered := ix.Range(start, end)
	for i := first; i < last; i++ {
		out = append(out, ix.Segment(i))
	}
	return out, covered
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
// chunk and give the tar byte ranges needed to reassemble it.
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
