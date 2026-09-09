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
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/awslabs/soci-snapshotter/util/ioutils"
	"github.com/opencontainers/go-digest"
)

// BuildOptions control how a layer is chunked.
type BuildOptions struct {
	// Large is the FastCDC profile used inside files larger than WholeFileMax.
	Large ChunkerParams
	// Small is the FastCDC profile used for the packed stream of files smaller
	// than SmallFileMax.
	Small ChunkerParams
	// WholeFileMax: files of at most this size (and at least SmallFileMax)
	// become exactly one chunk.
	WholeFileMax int
	// SmallFileMax: files smaller than this are packed together in tar order.
	SmallFileMax int
	// MetaExtentMax bounds the span of tar offsets one meta chunk (headers,
	// padding) may cover. Meta bytes are sparse (a 512-byte header between
	// two large files), so without a bound a single meta chunk could reach
	// across tens of megabytes of payload and never be completable from the
	// few neighbouring spans the runtime is willing to inflate. Keep it at or
	// below the span size.
	MetaExtentMax int
	// LayerDigest and ZtocDigest bind the index to its sources.
	LayerDigest digest.Digest
	ZtocDigest  digest.Digest
}

// DefaultBuildOptions is the measured production profile.
func DefaultBuildOptions() BuildOptions {
	return BuildOptions{
		Large:         DefaultLargeParams,
		Small:         DefaultSmallParams,
		WholeFileMax:  1 * MiB,
		SmallFileMax:  16 * KiB,
		MetaExtentMax: 4 * MiB,
	}
}

// Profile renders the options as the string stored in the index header.
func (o BuildOptions) Profile() string {
	return fmt.Sprintf("fastcdc/%d/%d/%d;whole<=%d;pack<%d@%d/%d/%d",
		o.Large.Min, o.Large.Target, o.Large.Max, o.WholeFileMax,
		o.SmallFileMax, o.Small.Min, o.Small.Target, o.Small.Max)
}

func (o BuildOptions) validate() error {
	if err := o.Large.Validate(); err != nil {
		return err
	}
	if err := o.Small.Validate(); err != nil {
		return err
	}
	if o.WholeFileMax <= 0 || o.SmallFileMax <= 0 || o.SmallFileMax > o.WholeFileMax || o.MetaExtentMax <= 0 {
		return errBadParams
	}
	return nil
}

// piece is a run of payload bytes buffered in a stream, remembered by its
// uncompressed tar offset so segments can be emitted when a chunk is cut.
type piece struct {
	uoff uint64 // tar offset of piece[0]
	off  int    // offset of the piece inside stream.buf
	n    int
}

// stream is a chunking domain: a byte buffer plus the tar pieces it came from.
// Chunks are cut whenever the buffer holds at least Max bytes, so the scanner
// runs once per chunk and the buffer never exceeds Max plus one read block.
type stream struct {
	params ChunkerParams
	flags  uint32
	buf    []byte
	pieces []piece
	// extentMax, if non-zero, flushes the stream before adding a piece that
	// would make the buffered pieces span more than extentMax tar bytes.
	extentMax uint64
}

func (s *stream) add(uoff uint64, data []byte, emit func([]byte, []piece, uint32)) {
	if s.extentMax > 0 && len(s.pieces) > 0 && uoff+uint64(len(data))-s.pieces[0].uoff > s.extentMax {
		s.flush(emit)
	}
	s.pieces = append(s.pieces, piece{uoff: uoff, off: len(s.buf), n: len(data)})
	s.buf = append(s.buf, data...)
	for len(s.buf) >= s.params.Max {
		n, ok := s.params.Cut(s.buf, false)
		if !ok {
			break
		}
		s.cut(n, emit)
	}
}

func (s *stream) flush(emit func([]byte, []piece, uint32)) {
	for len(s.buf) > 0 {
		n, _ := s.params.Cut(s.buf, true)
		s.cut(n, emit)
	}
	s.buf = s.buf[:0]
	s.pieces = s.pieces[:0]
}

// cut emits the first n bytes of the buffer as one chunk together with the
// pieces (clipped to the chunk) that fall inside it, then shifts the buffer.
func (s *stream) cut(n int, emit func([]byte, []piece, uint32)) {
	var inside []piece
	rest := s.pieces[:0]
	for _, p := range s.pieces {
		switch {
		case p.off+p.n <= n:
			inside = append(inside, p)
		case p.off >= n:
			p.off -= n
			rest = append(rest, p)
		default: // straddles the cut: split
			head := piece{uoff: p.uoff, off: p.off, n: n - p.off}
			inside = append(inside, head)
			rest = append(rest, piece{uoff: p.uoff + uint64(head.n), off: 0, n: p.n - head.n})
		}
	}
	emit(s.buf[:n], inside, s.flags)
	s.buf = append(s.buf[:0], s.buf[n:]...)
	s.pieces = rest
}

// Builder accumulates a Manifest from a stream of regular-file payloads.
type Builder struct {
	opts    BuildOptions
	m       Manifest
	ids     map[[sha256.Size]byte]uint32
	small   stream
	large   stream
	meta    stream // non-payload tar bytes: headers, padding, PAX records, trailer
	scratch []byte
}

// NewBuilder returns a builder for the given options.
func NewBuilder(opts BuildOptions) (*Builder, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	return &Builder{
		opts: opts,
		m: Manifest{
			LayerDigest: opts.LayerDigest,
			ZtocDigest:  opts.ZtocDigest,
			Profile:     opts.Profile(),
		},
		ids:   make(map[[sha256.Size]byte]uint32),
		small: stream{params: opts.Small, flags: ChunkPacked},
		large: stream{params: opts.Large, flags: ChunkCDC},
		meta:  stream{params: opts.Small, flags: ChunkMeta, extentMax: uint64(opts.MetaExtentMax)},
	}, nil
}

func (b *Builder) emit(data []byte, pieces []piece, flags uint32) {
	sum := sha256.Sum256(data)
	id, ok := b.ids[sum]
	if !ok {
		id = uint32(len(b.m.Chunks))
		b.ids[sum] = id
		b.m.Chunks = append(b.m.Chunks, Chunk{Digest: sum, Size: uint32(len(data)), Flags: flags})
	}
	for _, p := range pieces {
		if p.n == 0 {
			continue
		}
		b.m.Segments = append(b.m.Segments, Segment{UOff: p.uoff, Len: uint32(p.n), Chunk: id, COff: uint32(p.off)})
	}
}

// AddFile consumes one regular file's payload. uoff is the uncompressed tar
// offset of its first payload byte, exactly as recorded in the zTOC's
// FileMetadata.UncompressedOffset, and size its length.
func (b *Builder) AddFile(uoff uint64, size int64, r io.Reader) error {
	if size <= 0 {
		return nil
	}
	b.m.PayloadBytes += uint64(size)
	if size < int64(b.opts.SmallFileMax) {
		return b.feed(&b.small, uoff, size, r)
	}
	// A large file is its own domain: close the packed stream first so a
	// packed chunk never crosses a large file. (The meta stream keeps going
	// across large files; its tar extent is bounded by MetaExtentMax.)
	b.small.flush(b.emit)
	if size <= int64(b.opts.WholeFileMax) {
		if cap(b.scratch) < int(size) {
			b.scratch = make([]byte, size)
		}
		buf := b.scratch[:size]
		if _, err := io.ReadFull(r, buf); err != nil {
			return fmt.Errorf("cas: read whole file at %d: %w", uoff, err)
		}
		b.emit(buf, []piece{{uoff: uoff, off: 0, n: int(size)}}, ChunkWholeFile)
		return nil
	}
	if err := b.feed(&b.large, uoff, size, r); err != nil {
		return err
	}
	b.large.flush(b.emit)
	return nil
}

const readBlock = 1 * MiB

func (b *Builder) feed(s *stream, uoff uint64, size int64, r io.Reader) error {
	if cap(b.scratch) < readBlock {
		b.scratch = make([]byte, readBlock)
	}
	blk := b.scratch[:readBlock]
	var done int64
	for done < size {
		want := int64(len(blk))
		if size-done < want {
			want = size - done
		}
		n, err := io.ReadFull(r, blk[:want])
		if err != nil && !(errors.Is(err, io.ErrUnexpectedEOF) && n > 0) {
			return fmt.Errorf("cas: read payload at %d: %w", uoff+uint64(done), err)
		}
		s.add(uoff+uint64(done), blk[:n], b.emit)
		done += int64(n)
	}
	return nil
}

// AddMeta consumes a run of non-payload tar bytes (headers, padding, PAX
// records, the end-of-archive trailer) starting at tar offset uoff.
func (b *Builder) AddMeta(uoff uint64, r io.Reader, size int64) error {
	if size <= 0 {
		return nil
	}
	return b.feed(&b.meta, uoff, size, r)
}

// Finish flushes pending data and returns the manifest.
func (b *Builder) Finish() *Manifest {
	b.small.flush(b.emit)
	b.large.flush(b.emit)
	b.meta.flush(b.emit)
	return &b.m
}

// BuildFromTar chunks an uncompressed tar stream: every regular file's
// payload through the payload domains, and every other byte (headers,
// padding, PAX records, trailer) through the meta domain, so the resulting
// index covers the whole archive. Offsets are computed the same way the zTOC
// builder computes FileMetadata.UncompressedOffset so the two artifacts agree
// byte for byte.
//
// The tar reader consumes header bytes itself, so meta regions are recovered
// by teeing the stream: everything the tar reader reads that is not payload is
// meta.
func BuildFromTar(r io.Reader, opts BuildOptions) (*Manifest, error) {
	b, err := NewBuilder(opts)
	if err != nil {
		return nil, err
	}
	tee := &metaTee{b: b}
	pt := ioutils.NewPositionTrackerReader(io.TeeReader(r, tee))
	tr := tar.NewReader(pt)
	for {
		hdr, err := tr.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("cas: tar header: %w", err)
		}
		// Go's tar reader normalises the legacy TypeRegA to TypeReg, matching
		// the zTOC builder's classification.
		if hdr.Typeflag != tar.TypeReg || hdr.Size == 0 {
			continue
		}
		start := uint64(pt.CurrentPos())
		if err := tee.flushMetaUpTo(start); err != nil {
			return nil, err
		}
		tee.skip(start, uint64(hdr.Size))
		if err := b.AddFile(start, hdr.Size, tr); err != nil {
			return nil, err
		}
	}
	// The end-of-archive marker and the blocking padding after it are
	// indexed too, so the index covers every byte the zTOC reports, but as
	// their own chunk: nothing ever reads the trailer, so keeping it out of
	// the last headers' chunk lets the spans holding those headers be
	// released without fetching the trailer's span.
	if err := tee.flushMetaUpTo(uint64(pt.CurrentPos())); err != nil {
		return nil, err
	}
	b.meta.flush(b.emit)
	if _, err := io.Copy(io.Discard, pt); err != nil {
		return nil, fmt.Errorf("cas: tar trailer: %w", err)
	}
	if err := tee.flushMetaUpTo(uint64(pt.CurrentPos())); err != nil {
		return nil, err
	}
	return b.Finish(), nil
}

// metaTee sees every byte of the tar as the tar reader consumes it and feeds
// the bytes outside payload ranges to the builder's meta domain.
type metaTee struct {
	b       *Builder
	pos     uint64 // tar offset of the next byte the tee will see
	skipTo  uint64 // payload bytes below this offset are not meta
	pending []byte // meta bytes seen but not yet handed to the builder
	pendAt  uint64 // tar offset of pending[0]
}

func (t *metaTee) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		if t.pos < t.skipTo {
			n := uint64(len(p))
			if t.skipTo-t.pos < n {
				n = t.skipTo - t.pos
			}
			p = p[n:]
			t.pos += n
			continue
		}
		if len(t.pending) == 0 {
			t.pendAt = t.pos
		}
		t.pending = append(t.pending, p...)
		t.pos += uint64(len(p))
		p = nil
	}
	return n, nil
}

// skip declares that [start, start+size) is payload, not meta.
func (t *metaTee) skip(start, size uint64) {
	t.skipTo = start + size
}

// flushMetaUpTo hands the pending meta bytes to the builder. They must end
// exactly at off: archive/tar reads headers in whole 512-byte blocks and
// payloads start on a block boundary, so it never reads ahead into a payload.
func (t *metaTee) flushMetaUpTo(off uint64) error {
	if len(t.pending) == 0 {
		return nil
	}
	if end := t.pendAt + uint64(len(t.pending)); end != off {
		return fmt.Errorf("cas: meta bytes [%d,%d) do not end at %d", t.pendAt, end, off)
	}
	if err := t.b.AddMeta(t.pendAt, bytes.NewReader(t.pending), int64(len(t.pending))); err != nil {
		return err
	}
	t.pending = t.pending[:0]
	return nil
}
