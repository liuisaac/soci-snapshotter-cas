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

package spanmanager

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/awslabs/soci-snapshotter/cas"
	commonmetrics "github.com/awslabs/soci-snapshotter/fs/metrics/common"
	"github.com/awslabs/soci-snapshotter/util/ioutils"
	"github.com/awslabs/soci-snapshotter/ztoc/compression"
	"github.com/containerd/log"
)

// Content-addressed chunk cache integration.
//
// With a chunk index attached, GetContents resolves the requested range to
// index segments. Meta segments (tar headers, padding) are served from the
// index itself; chunk segments are served from the node-global store when
// resident. Missing chunks are fetched at deflate-block granularity: the
// index carries every block boundary of the layer, a block boundary is a
// zTOC checkpoint without its 32 KiB window, and the window is rebuilt from
// resident chunks and index meta bytes. So a changed 512-byte header or a
// changed chunk costs the registry one block (~50 KiB uncompressed), not a
// 4 MiB span. Fetched bytes are verified against the chunk digests in the
// index, published, and served.
//
// The per-layer span cache is not written on this path. It remains the
// fallback: any failure of the chunk path for a range (store full, digest
// mismatch, window unavailable and checkpoint path failing) serves that
// range through getContentsFromSpans exactly as without the feature.
//
// Invariants relied upon:
//   - chunks referenced by this layer are pinned in the store from AttachCAS
//     until Close, so a `chunked` span's bytes cannot be evicted underneath
//     it; a missing chunk therefore means corruption and triggers a refetch;
//   - the index was validated against the layer and zTOC digests by the
//     caller, and its checksum verified, so offsets, block boundaries and
//     meta bytes are trustworthy;
//   - the store verifies content against its digest on publish, and this
//     file verifies every fetched chunk before serving it, so no byte ever
//     reaches a reader without matching a digest from the trusted index.

const (
	// windowSize is the deflate LZ77 window a block boundary needs.
	windowSize = 32 * 1024
	// maxFetchUncompressed bounds one inflate buffer. Ranges larger than
	// this are split.
	maxFetchUncompressed = 4 << 20
	// maxConcurrentFetches bounds inflate buffers daemon-wide.
	maxConcurrentFetches = 8
	// defaultCoalesceBytes is the compressed gap below which two needed
	// block ranges are fetched as one request.
	defaultCoalesceBytes = 128 << 10
)

// fetchSem bounds the number of chunk fetches (and their buffers) in flight
// across all layers.
var fetchSem = make(chan struct{}, maxConcurrentFetches)

// ErrChunkDigestMismatch is returned when bytes fetched from the registry do
// not hash to the digest the chunk index promises.
var ErrChunkDigestMismatch = errors.New("cas: fetched chunk does not match index digest")

type casAttachment struct {
	index    *cas.Index
	store    *cas.Store
	pub      *cas.Publisher
	layerKey string
	coalesce uint64

	// refs counts users of the index: one for the span manager plus one per
	// operation in flight. The last one out unmaps the index.
	refs    atomic.Int64
	closing atomic.Bool

	// inflight deduplicates concurrent fetches of the same chunk and keeps
	// freshly fetched bytes reachable until the store has them, so a
	// sequential read does not refetch a chunk whose publish is still queued.
	mu       sync.Mutex
	inflight map[uint32]*chunkCall
	// recentRanges holds the tail of the last inflated range. Chunk
	// boundaries fall mid-block, so consecutive fetches (the background
	// fetcher walking spans, a file read sequentially) would otherwise fetch
	// and inflate the shared block twice. Bounded to maxRecentTail bytes so
	// the per-layer heap cost is a block, not a span.
	recentRanges []fetchRange
}

// maxRecentTail bounds the inflated bytes kept for reuse per layer.
const maxRecentTail = 256 << 10

type chunkCall struct {
	done chan struct{}
	data []byte
	err  error
}

func (c *casAttachment) acquire() bool {
	if c.closing.Load() {
		return false
	}
	c.refs.Add(1)
	if c.closing.Load() {
		c.release()
		return false
	}
	return true
}

func (c *casAttachment) release() {
	if c.refs.Add(-1) == 0 {
		c.index.Close()
	}
}

// AttachCAS enables the chunk cache for this layer. It pins every chunk the
// index references so nothing this layer may need can be evicted while it
// is mounted. index is owned by the span manager after a successful attach
// and closed by Close.
func (m *SpanManager) AttachCAS(index *cas.Index, store *cas.Store, pub *cas.Publisher, layerKey string) error {
	if index == nil || store == nil || pub == nil {
		return errors.New("cas: index, store and publisher are required")
	}
	if m.cas.Load() != nil {
		return errors.New("cas: already attached")
	}
	if index.LayerDigest() != "" && index.LayerDigest() != m.layerSha {
		return fmt.Errorf("%w: index built for layer %s, attaching to %s", cas.ErrIndexMismatch, index.LayerDigest(), m.layerSha)
	}
	n := index.NumChunks()
	digests := make([][sha256.Size]byte, n)
	for i := uint64(0); i < n; i++ {
		digests[i] = index.Chunk(i).Digest
	}
	if err := store.Pin(layerKey, digests); err != nil {
		return err
	}
	c := &casAttachment{
		index:    index,
		store:    store,
		pub:      pub,
		layerKey: layerKey,
		coalesce: defaultCoalesceBytes,
		inflight: make(map[uint32]*chunkCall),
	}
	c.refs.Store(1)
	m.cas.Store(c)
	return nil
}

// CASAttached reports whether a chunk index is attached.
func (m *SpanManager) CASAttached() bool { return m.cas.Load() != nil }

func (m *SpanManager) closeCAS() {
	c := m.cas.Swap(nil)
	if c == nil {
		return
	}
	c.closing.Store(true)
	if err := c.store.Unpin(c.layerKey); err != nil && !errors.Is(err, cas.ErrClosed) {
		log.L.WithError(err).Warnf("cas: unpin layer %s", c.layerKey)
	}
	c.release()
}

// segSource is where one segment of a read is served from.
type segSource struct {
	seg    cas.Segment
	lo, hi compression.Offset // clipped to the request
	handle *cas.Handle        // resident chunk
	data   []byte             // freshly fetched chunk (whole chunk)
}

// getContentsCAS serves [start, end) from index meta bytes, resident chunks
// and block-granular fetches; on any failure the range falls back to spans.
func (m *SpanManager) getContentsCAS(c *casAttachment, start, end compression.Offset) (io.ReadCloser, error) {
	first, last, covered := c.index.Range(uint64(start), uint64(end))
	if !covered {
		commonmetrics.IncOperationCount(commonmetrics.CASFallbackCount, m.layerSha)
		return m.getContentsFromSpans(start, end)
	}
	if !c.acquire() {
		return m.getContentsFromSpans(start, end)
	}
	defer c.release()

	sources := make([]segSource, 0, last-first)
	var missing []uint32
	seenMissing := map[uint32]struct{}{}
	closeAll := func() {
		for _, s := range sources {
			if s.handle != nil {
				s.handle.Close()
			}
		}
	}
	var hitBytes, missBytes int64
	for i := first; i < last; i++ {
		seg := c.index.Segment(i)
		lo, hi := compression.Offset(seg.UOff), compression.Offset(seg.End())
		if lo < start {
			lo = start
		}
		if hi > end {
			hi = end
		}
		if hi <= lo {
			continue
		}
		src := segSource{seg: seg, lo: lo, hi: hi}
		if !seg.IsMeta() {
			ch := c.index.Chunk(uint64(seg.Chunk))
			if h, err := c.store.Open(ch.Digest); err == nil {
				src.handle = h
				hitBytes += int64(hi - lo)
			} else if data := c.recent(seg.Chunk); data != nil {
				src.data = data
				hitBytes += int64(hi - lo)
			} else {
				if _, ok := seenMissing[seg.Chunk]; !ok {
					seenMissing[seg.Chunk] = struct{}{}
					missing = append(missing, seg.Chunk)
				}
				missBytes += int64(hi - lo)
			}
		}
		sources = append(sources, src)
	}
	if len(missing) > 0 {
		fetched, err := m.fetchChunks(c, missing)
		if err != nil {
			closeAll()
			log.L.WithError(err).Debugf("cas: chunk fetch for [%d,%d) failed; using span path", start, end)
			commonmetrics.IncOperationCount(commonmetrics.CASFallbackCount, m.layerSha)
			return m.getContentsFromSpans(start, end)
		}
		for i := range sources {
			if sources[i].handle == nil && sources[i].data == nil && !sources[i].seg.IsMeta() {
				sources[i].data = fetched[sources[i].seg.Chunk]
			}
		}
	}
	if hitBytes > 0 {
		commonmetrics.AddBytesCount(commonmetrics.CASBytesHit, m.layerSha, hitBytes)
	}
	if missBytes > 0 {
		commonmetrics.AddBytesCount(commonmetrics.CASBytesMiss, m.layerSha, missBytes)
	}
	readers := make([]io.ReadCloser, 0, len(sources))
	for _, s := range sources {
		off := int64(s.seg.COff) + int64(s.lo-compression.Offset(s.seg.UOff))
		n := int64(s.hi - s.lo)
		switch {
		case s.seg.IsMeta():
			readers = append(readers, io.NopCloser(bytes.NewReader(c.index.Meta(uint32(off), uint32(n)))))
		case s.handle != nil:
			readers = append(readers, ioutils.NewSectionReadCloser(io.NewSectionReader(s.handle, off, n), s.handle))
		default:
			readers = append(readers, io.NopCloser(bytes.NewReader(s.data[off:off+n])))
		}
	}
	if len(readers) == 1 {
		return readers[0], nil
	}
	return ioutils.NewMultiReadCloser(readers), nil
}

// recent returns the bytes of a chunk fetched moments ago whose publish has
// not landed yet, or nil.
func (c *casAttachment) recent(id uint32) []byte {
	c.mu.Lock()
	call := c.inflight[id]
	c.mu.Unlock()
	if call == nil {
		return nil
	}
	select {
	case <-call.done:
		if call.err == nil {
			return call.data
		}
	default:
	}
	return nil
}

// readChunkedSpan serves [offset, offset+size) of a span in the `chunked`
// state straight from chunk files and index meta. Any miss is reported so the
// caller can demote the span and refetch it.
func (m *SpanManager) readChunkedSpan(c *casAttachment, s *span, offset, size compression.Offset) (io.ReadCloser, error) {
	start := s.startUncompOffset + offset
	end := start + size
	first, last, covered := c.index.Range(uint64(start), uint64(end))
	if !covered {
		return nil, fmt.Errorf("cas: chunked span %d range [%d,%d) not covered by index", s.id, start, end)
	}
	var readers []io.ReadCloser
	for i := first; i < last; i++ {
		seg := c.index.Segment(i)
		lo, hi := compression.Offset(seg.UOff), compression.Offset(seg.End())
		if lo < start {
			lo = start
		}
		if hi > end {
			hi = end
		}
		if hi <= lo {
			continue
		}
		off := int64(seg.COff) + int64(lo-compression.Offset(seg.UOff))
		n := int64(hi - lo)
		if seg.IsMeta() {
			readers = append(readers, io.NopCloser(bytes.NewReader(c.index.Meta(uint32(off), uint32(n)))))
			continue
		}
		ch := c.index.Chunk(uint64(seg.Chunk))
		h, err := c.store.Open(ch.Digest)
		if err != nil {
			for _, r := range readers {
				r.Close()
			}
			commonmetrics.IncOperationCount(commonmetrics.CASChunkCorruptCount, m.layerSha)
			return nil, fmt.Errorf("cas: chunk %s of chunked span %d missing: %w", ch.Hex(), s.id, err)
		}
		readers = append(readers, ioutils.NewSectionReadCloser(io.NewSectionReader(h, off, n), h))
	}
	if len(readers) == 1 {
		return readers[0], nil
	}
	return ioutils.NewMultiReadCloser(readers), nil
}

// missingChunks returns the distinct chunks overlapping [lo, hi) that are
// not resident, in offset order.
func (m *SpanManager) missingChunks(c *casAttachment, lo, hi uint64) []uint32 {
	first, last, _ := c.index.Range(lo, hi)
	var out []uint32
	seen := map[uint32]struct{}{}
	for i := first; i < last; i++ {
		seg := c.index.Segment(i)
		if seg.IsMeta() {
			continue
		}
		if _, ok := seen[seg.Chunk]; ok {
			continue
		}
		seen[seg.Chunk] = struct{}{}
		if !c.store.Has(c.index.Chunk(uint64(seg.Chunk)).Digest) {
			out = append(out, seg.Chunk)
		}
	}
	return out
}

type chunkWait struct {
	id   uint32
	call *chunkCall
}

// fetchChunks obtains the bytes of the given chunks from the registry (or
// from a concurrent fetch of the same chunk), verifies and publishes them.
func (m *SpanManager) fetchChunks(c *casAttachment, ids []uint32) (map[uint32][]byte, error) {
	out := make(map[uint32][]byte, len(ids))
	var mine []uint32
	var waits []chunkWait
	c.mu.Lock()
	for _, id := range ids {
		if call, ok := c.inflight[id]; ok {
			waits = append(waits, chunkWait{id, call})
			continue
		}
		c.inflight[id] = &chunkCall{done: make(chan struct{})}
		mine = append(mine, id)
	}
	c.mu.Unlock()

	var firstErr error
	if len(mine) > 0 {
		results, err := m.fetchChunkSet(c, mine)
		firstErr = err
		for _, id := range mine {
			c.mu.Lock()
			call := c.inflight[id]
			c.mu.Unlock()
			call.err = err
			if err == nil {
				call.data = results[id]
				out[id] = results[id]
			}
			close(call.done)
			if err == nil {
				m.publishChunk(c, id, results[id])
			} else {
				c.forget(id)
			}
		}
	}
	for _, w := range waits {
		<-w.call.done
		if w.call.err != nil {
			if firstErr == nil {
				firstErr = w.call.err
			}
			continue
		}
		out[w.id] = w.call.data
	}
	return out, firstErr
}

func (c *casAttachment) forget(id uint32) {
	c.mu.Lock()
	delete(c.inflight, id)
	c.mu.Unlock()
}

// publishChunk hands verified bytes to the publisher; the in-flight entry is
// dropped once the store has them (or the publish failed).
func (m *SpanManager) publishChunk(c *casAttachment, id uint32, data []byte) {
	ch := c.index.Chunk(uint64(id))
	err := c.pub.Submit(ch.Digest, data, func(err error) {
		if err != nil && !errors.Is(err, cas.ErrClosed) {
			log.L.WithError(err).Debugf("cas: publish %s", ch.Hex())
		}
		c.forget(id)
	})
	if err != nil {
		commonmetrics.IncOperationCount(commonmetrics.CASChunkDroppedCount, m.layerSha)
		c.forget(id)
		return
	}
	commonmetrics.IncOperationCount(commonmetrics.CASChunkPublishCount, m.layerSha)
}

// urange is a half-open uncompressed range.
type urange struct{ lo, hi uint64 }

// fetchRange is one registry request: compressed [cs, ce) inflating to
// uncompressed [us, ue).
type fetchRange struct {
	cs, ce, us, ue uint64
	bits           uint8
	out            []byte
}

// fetchChunkSet fetches, inflates, verifies and returns the given chunks.
func (m *SpanManager) fetchChunkSet(c *casAttachment, ids []uint32) (map[uint32][]byte, error) {
	// 1. tar ranges the chunks occupy
	var need []urange
	segsOf := make(map[uint32][]cas.Segment, len(ids))
	for _, id := range ids {
		segs := c.index.ChunkSegments(id, nil)
		segsOf[id] = segs
		for _, s := range segs {
			need = append(need, urange{s.UOff, s.End()})
		}
	}
	sort.Slice(need, func(i, j int) bool { return need[i].lo < need[j].lo })
	merged := need[:0]
	for _, r := range need {
		if len(merged) > 0 && r.lo <= merged[len(merged)-1].hi {
			if r.hi > merged[len(merged)-1].hi {
				merged[len(merged)-1].hi = r.hi
			}
			continue
		}
		merged = append(merged, r)
	}

	// 2. block ranges covering them, minus what a recent fetch already
	// inflated, coalesced across small compressed gaps
	if !c.index.LayerUncompressed() && c.index.NumBlocks() == 0 {
		return nil, errors.New("cas: layer has no block table")
	}
	c.mu.Lock()
	avail := append([]fetchRange{}, c.recentRanges...)
	c.mu.Unlock()
	var ranges []fetchRange
	for _, r := range merged {
		// trim the part a recent range already holds
		for _, rr := range avail {
			if r.lo >= rr.us && r.lo < rr.ue {
				r.lo = rr.ue
			}
			if r.hi > rr.us && r.hi <= rr.ue {
				r.hi = rr.us
			}
		}
		if r.hi <= r.lo {
			continue
		}
		var fr fetchRange
		if c.index.LayerUncompressed() {
			fr = fetchRange{cs: r.lo, ce: r.hi, us: r.lo, ue: r.hi}
		} else {
			b0, _ := c.index.BlockContaining(r.lo)
			b1, _ := c.index.BlockContaining(r.hi - 1)
			cs, ce, us, ue := c.index.BlockRange(b0, b1)
			fr = fetchRange{cs: cs, ce: ce, us: us, ue: ue, bits: c.index.Block(b0).Bits}
		}
		if n := len(ranges); n > 0 {
			prev := &ranges[n-1]
			if fr.us >= prev.us && fr.cs < prev.ce+c.coalesce && fr.ue-prev.us <= maxFetchUncompressed {
				if fr.ce > prev.ce {
					prev.ce = fr.ce
				}
				if fr.ue > prev.ue {
					prev.ue = fr.ue
				}
				continue
			}
		}
		ranges = append(ranges, fr)
	}

	// 3. fetch and inflate, bounded daemon-wide
	fetchSem <- struct{}{}
	defer func() { <-fetchSem }()
	for i := range ranges {
		fr := &ranges[i]
		if err := m.fetchAndInflate(c, fr, avail); err != nil {
			return nil, err
		}
		avail = append(avail, *fr)
	}
	ranges = avail
	if last := ranges[len(ranges)-1]; last.ue > last.us {
		// keep the tail of the last range: the last block (shared with the
		// next chunk) plus enough history for the next block's window
		n := last.ue - last.us
		if n > maxRecentTail {
			n = maxRecentTail
		}
		tail := fetchRange{us: last.ue - n, ue: last.ue, out: append([]byte{}, last.out[last.ue-last.us-n:]...)}
		c.mu.Lock()
		c.recentRanges = []fetchRange{tail}
		c.mu.Unlock()
	}

	// 4. assemble and verify chunks
	out := make(map[uint32][]byte, len(ids))
	for _, id := range ids {
		ch := c.index.Chunk(uint64(id))
		data := make([]byte, ch.Size)
		for _, s := range segsOf[id] {
			if !copyFromRanges(ranges, data[s.COff:s.COff+s.Len], s.UOff) {
				return nil, fmt.Errorf("cas: internal: segment at %d not covered by fetched ranges", s.UOff)
			}
		}
		if sha256.Sum256(data) != ch.Digest {
			commonmetrics.IncOperationCount(commonmetrics.CASChunkDigestMismatchCount, m.layerSha)
			return nil, fmt.Errorf("%w: chunk %s", ErrChunkDigestMismatch, ch.Hex())
		}
		out[id] = data
	}
	return out, nil
}

func copyFromRanges(ranges []fetchRange, dst []byte, uoff uint64) bool {
	for len(dst) > 0 {
		found := false
		for i := range ranges {
			fr := &ranges[i]
			if uoff >= fr.us && uoff < fr.ue {
				n := copy(dst, fr.out[uoff-fr.us:])
				dst = dst[n:]
				uoff += uint64(n)
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// fetchAndInflate fills fr.out. The window comes, in order of preference,
// from already inflated ranges, from resident chunks and index meta, or,
// failing that, from the zTOC checkpoint of the span (which stores its own
// window) at the cost of fetching from the span start.
func (m *SpanManager) fetchAndInflate(c *casAttachment, fr *fetchRange, avail []fetchRange) error {
	if c.index.LayerUncompressed() {
		buf := make([]byte, fr.ce-fr.cs)
		if err := m.readCompressed(buf, fr.cs); err != nil {
			return err
		}
		fr.out = buf
		return nil
	}
	if dict, ok := m.windowFor(c, fr.us, avail); ok {
		comp := make([]byte, fr.ce-fr.cs)
		if err := m.readCompressed(comp, fr.cs); err != nil {
			return err
		}
		out, err := compression.InflateWithDictionary(comp, fr.bits, dict, int(fr.ue-fr.us))
		if err == nil {
			fr.out = out
			return nil
		}
		log.L.WithError(err).Debugf("cas: block inflate at %d failed; using checkpoint", fr.us)
	}
	// checkpoint path: fetch from the span start, extract with the stored window
	commonmetrics.IncOperationCount(commonmetrics.CASWindowFallbackCount, m.layerSha)
	spanID := m.zinfo.UncompressedOffsetToSpanID(compression.Offset(fr.us))
	s := m.spans[spanID]
	cs := uint64(s.startCompOffset)
	if cs > fr.cs {
		cs = fr.cs
	}
	comp := make([]byte, fr.ce-cs)
	if err := m.readCompressed(comp, cs); err != nil {
		return err
	}
	out, err := m.zinfo.ExtractDataFromBuffer(comp, compression.Offset(fr.ue-fr.us), compression.Offset(fr.us), spanID)
	if err != nil {
		return err
	}
	fr.out = out
	return nil
}

// readCompressed reads compressed layer bytes at off, counting registry
// traffic.
func (m *SpanManager) readCompressed(buf []byte, off uint64) error {
	n, err := m.r.ReadAt(buf, int64(off))
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if n != len(buf) {
		return fmt.Errorf("cas: short read of compressed range at %d: %d of %d", off, n, len(buf))
	}
	commonmetrics.AddBytesCount(commonmetrics.CASRegistryBytesFetched, m.layerSha, int64(len(buf)))
	commonmetrics.IncOperationCount(commonmetrics.CASRangeRequestCount, m.layerSha)
	return nil
}

// windowFor assembles the 32 KiB of uncompressed bytes preceding us from
// local data. ok is false if any byte is unavailable.
func (m *SpanManager) windowFor(c *casAttachment, us uint64, avail []fetchRange) ([]byte, bool) {
	if us == 0 {
		return nil, true
	}
	lo := uint64(0)
	if us > windowSize {
		lo = us - windowSize
	}
	dict := make([]byte, us-lo)
	pos := lo
	for pos < us {
		fromRange := false
		for i := range avail {
			rr := &avail[i]
			if pos >= rr.us && pos < rr.ue {
				n := uint64(copy(dict[pos-lo:], rr.out[pos-rr.us:]))
				pos += n
				fromRange = true
				break
			}
		}
		if fromRange {
			continue
		}
		first, last, covered := c.index.Range(pos, pos+1)
		if !covered || first >= last {
			return nil, false
		}
		seg := c.index.Segment(first)
		n := seg.End() - pos
		if n > us-pos {
			n = us - pos
		}
		off := int64(seg.COff) + int64(pos-seg.UOff)
		if seg.IsMeta() {
			copy(dict[pos-lo:], c.index.Meta(uint32(off), uint32(n)))
		} else {
			ch := c.index.Chunk(uint64(seg.Chunk))
			if data := c.recent(seg.Chunk); data != nil {
				copy(dict[pos-lo:], data[off:off+int64(n)])
			} else {
				h, err := c.store.Open(ch.Digest)
				if err != nil {
					return nil, false
				}
				_, err = h.ReadAt(dict[pos-lo:pos-lo+n], off)
				h.Close()
				if err != nil {
					return nil, false
				}
			}
		}
		pos += n
	}
	return dict, true
}

// fetchSpanChunks fetches every non-resident chunk overlapping the span and
// marks it chunked. Used by the background fetcher and prefetch. Caller
// holds s.mu and has verified the span is unrequested.
func (m *SpanManager) fetchSpanChunks(c *casAttachment, s *span) error {
	if !c.acquire() {
		return errors.New("cas: attachment closing")
	}
	defer c.release()
	ids := m.missingChunks(c, uint64(s.startUncompOffset), uint64(s.endUncompOffset))
	if len(ids) > 0 {
		if _, err := m.fetchChunks(c, ids); err != nil {
			return err
		}
	} else {
		commonmetrics.IncOperationCount(commonmetrics.CASBackgroundFetchSkippedCount, m.layerSha)
	}
	return s.setState(chunked)
}
