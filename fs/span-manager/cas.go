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
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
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
// With a chunk index attached, GetContents consults the node-global chunk
// store first. Hits are served with pread from immutable chunk files. Misses
// go through the stock span path unchanged (same registry fetches, same
// per-layer span cache) and afterwards the span's bytes are cut into chunks
// and handed to the publisher. A chunk that straddles a span boundary is
// completed only from spans that are already on local disk, never by fetching
// a neighbour. Once every chunk overlapping a span is resident the per-layer
// copy of the span is deleted and the span moves to the `chunked` state.
//
// Invariants relied upon:
//   - chunks referenced by this layer are pinned in the store from AttachCAS
//     until Close, so a `chunked` span's bytes cannot be evicted underneath
//     it; a missing chunk therefore means corruption and triggers a refetch;
//   - the chunk index was validated against the layer and zTOC digests by the
//     caller, so its offsets are trustworthy;
//   - the store verifies content against its digest on publish, so a
//     resident chunk is exactly the bytes the index promises.

const (
	// maxConcurrentPublish bounds span publications in flight per layer; each
	// holds at most one span buffer plus its immediate neighbours.
	maxConcurrentPublish = 2
	// maxNeighbourSpans bounds how far a straddling chunk may reach into
	// adjacent spans when being completed from local data.
	maxNeighbourSpans = 2
)

type casAttachment struct {
	index    *cas.Index
	store    *cas.Store
	pub      *cas.Publisher
	layerKey string
	sem      chan struct{}
	// inflight marks spans with a publication scheduled or running.
	inflight []atomic.Bool
	// refs counts users of the index: one for the span manager plus one per
	// publication goroutine. The last one out unmaps the index, so Close
	// never blocks on background work and never unmaps under a reader.
	refs    atomic.Int64
	closing atomic.Bool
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
	if m.cas != nil {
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
	m.cas = &casAttachment{
		index:    index,
		store:    store,
		pub:      pub,
		layerKey: layerKey,
		sem:      make(chan struct{}, maxConcurrentPublish),
		inflight: make([]atomic.Bool, len(m.spans)),
	}
	m.cas.refs.Store(1)
	return nil
}

// CASAttached reports whether a chunk index is attached.
func (m *SpanManager) CASAttached() bool { return m.cas != nil }

func (m *SpanManager) closeCAS() {
	c := m.cas
	if c == nil {
		return
	}
	m.cas = nil
	c.closing.Store(true)
	if err := c.store.Unpin(c.layerKey); err != nil && !errors.Is(err, cas.ErrClosed) {
		log.L.WithError(err).Warnf("cas: unpin layer %s", c.layerKey)
	}
	c.release()
}

// getContentsCAS serves [start, end) from resident chunks where possible and
// from spans otherwise.
func (m *SpanManager) getContentsCAS(c *casAttachment, start, end compression.Offset) (io.ReadCloser, error) {
	first, last, covered := c.index.Range(uint64(start), uint64(end))
	if !covered {
		commonmetrics.IncOperationCount(commonmetrics.CASFallbackCount, m.layerSha)
		return m.getContentsFromSpans(start, end)
	}

	var (
		readers  []io.ReadCloser
		missLo   compression.Offset
		missHi   compression.Offset
		inMiss   bool
		hitBytes int64
	)
	closeAll := func() {
		for _, r := range readers {
			r.Close()
		}
	}
	flushMiss := func() error {
		if !inMiss {
			return nil
		}
		rc, err := m.getContentsFromSpans(missLo, missHi)
		if err != nil {
			return err
		}
		readers = append(readers, rc)
		commonmetrics.AddBytesCount(commonmetrics.CASBytesMiss, m.layerSha, int64(missHi-missLo))
		m.schedulePublish(c, missLo, missHi)
		inMiss = false
		return nil
	}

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
		ch := c.index.Chunk(uint64(seg.Chunk))
		f, err := c.store.Open(ch.Digest)
		if err != nil {
			if !inMiss {
				missLo, inMiss = lo, true
			}
			missHi = hi
			continue
		}
		if err := flushMiss(); err != nil {
			f.Close()
			closeAll()
			return nil, err
		}
		off := int64(seg.COff) + int64(lo-compression.Offset(seg.UOff))
		readers = append(readers, ioutils.NewSectionReadCloser(io.NewSectionReader(f, off, int64(hi-lo)), f))
		hitBytes += int64(hi - lo)
	}
	if err := flushMiss(); err != nil {
		closeAll()
		return nil, err
	}
	if hitBytes > 0 {
		commonmetrics.AddBytesCount(commonmetrics.CASBytesHit, m.layerSha, hitBytes)
	}
	if len(readers) == 1 {
		return readers[0], nil
	}
	return ioutils.NewMultiReadCloser(readers), nil
}

// readChunkedSpan serves [offset, offset+size) of a span in the `chunked`
// state straight from chunk files. Any miss is reported so the caller can
// demote the span and refetch it.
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
		ch := c.index.Chunk(uint64(seg.Chunk))
		f, err := c.store.Open(ch.Digest)
		if err != nil {
			for _, r := range readers {
				r.Close()
			}
			commonmetrics.IncOperationCount(commonmetrics.CASChunkCorruptCount, m.layerSha)
			return nil, fmt.Errorf("cas: chunk %s of chunked span %d missing: %w", ch.Hex(), s.id, err)
		}
		off := int64(seg.COff) + int64(lo-compression.Offset(seg.UOff))
		readers = append(readers, ioutils.NewSectionReadCloser(io.NewSectionReader(f, off, int64(hi-lo)), f))
	}
	if len(readers) == 1 {
		return readers[0], nil
	}
	return ioutils.NewMultiReadCloser(readers), nil
}

// allChunksResident reports whether every chunk overlapping the span is in
// the store (as a hint; only Open is race-free, but pinned chunks cannot be
// evicted, so for an attached layer the hint is reliable).
func (m *SpanManager) allChunksResident(c *casAttachment, s *span) bool {
	if s.endUncompOffset <= s.startUncompOffset {
		return true
	}
	// Header/padding gaps inside a span are fine: they are never read. What
	// matters is that every segment in the span has its chunk resident.
	first, last, _ := c.index.Range(uint64(s.startUncompOffset), uint64(s.endUncompOffset))
	ok := true
	var prev uint32
	seen := false
	for i := first; i < last; i++ {
		seg := c.index.Segment(i)
		if seen && seg.Chunk == prev {
			continue
		}
		seen, prev = true, seg.Chunk
		if !c.store.Has(c.index.Chunk(uint64(seg.Chunk)).Digest) {
			ok = false
			break
		}
	}
	return ok
}

// schedulePublish asks for every span covering [lo, hi) to be chunked and
// published in the background, bounded by maxConcurrentPublish.
func (m *SpanManager) schedulePublish(c *casAttachment, lo, hi compression.Offset) {
	if hi <= lo {
		return
	}
	spanStart := m.zinfo.UncompressedOffsetToSpanID(lo)
	spanEnd := m.zinfo.UncompressedOffsetToSpanID(hi - 1)
	for id := spanStart; id <= spanEnd; id++ {
		if int(id) >= len(c.inflight) || !c.inflight[id].CompareAndSwap(false, true) {
			continue
		}
		if !c.acquire() {
			c.inflight[id].Store(false)
			continue
		}
		go func(id compression.SpanID) {
			defer c.release()
			c.sem <- struct{}{}
			defer func() {
				<-c.sem
				c.inflight[id].Store(false)
			}()
			if c.closing.Load() {
				return
			}
			m.publishSpan(c, id)
		}(id)
	}
}

// readLocalSpan returns the uncompressed bytes of a span if they can be
// produced without any registry access (state uncompressed or fetched).
func (m *SpanManager) readLocalSpan(s *span) ([]byte, bool) {
	if s.checkState(uncompressed) {
		rc, err := m.getSpanFromCache(s.id, 0, s.endUncompOffset-s.startUncompOffset)
		if err != nil {
			return nil, false
		}
		defer rc.Close()
		buf, err := io.ReadAll(rc)
		return buf, err == nil
	}
	if !s.checkState(fetched) {
		return nil, false
	}
	// The fetched -> uncompressed upgrade rewrites the cache file under
	// s.mu; hold it so we read a consistent representation.
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.checkState(uncompressed):
		rc, err := m.getSpanFromCache(s.id, 0, s.endUncompOffset-s.startUncompOffset)
		if err != nil {
			return nil, false
		}
		defer rc.Close()
		buf, err := io.ReadAll(rc)
		return buf, err == nil
	case s.checkState(fetched):
		rc, err := m.getSpanFromCache(s.id, 0, s.endCompOffset-s.startCompOffset)
		if err != nil {
			return nil, false
		}
		defer rc.Close()
		comp, err := io.ReadAll(rc)
		if err != nil {
			return nil, false
		}
		buf, err := m.uncompressSpan(s, comp)
		return buf, err == nil
	}
	return nil, false
}

// publishSpan cuts every chunk overlapping the span out of local data and
// hands the ones that could be completed to the publisher. When all chunks
// of the span are resident afterwards, the span is released to the store.
func (m *SpanManager) publishSpan(c *casAttachment, id compression.SpanID) {
	s := m.spans[id]
	if s.checkState(chunked) {
		return
	}
	if m.allChunksResident(c, s) {
		m.releaseSpan(c, s)
		return
	}
	buf, ok := m.readLocalSpan(s)
	if !ok {
		return
	}
	spanLo, spanHi := uint64(s.startUncompOffset), uint64(s.endUncompOffset)
	first, last, _ := c.index.Range(spanLo, spanHi)

	neighbours := map[compression.SpanID][]byte{id: buf}
	// bytesFor copies [lo, hi) of the uncompressed tar into dst using local
	// data only: this span's buffer, a neighbour's per-layer cached copy, or
	// a neighbour's resident chunks. It reports false if a needed span is
	// not local.
	bytesFor := func(dst []byte, lo, hi uint64) bool {
		for lo < hi {
			sid := m.zinfo.UncompressedOffsetToSpanID(compression.Offset(lo))
			if sid > id+maxNeighbourSpans || sid+maxNeighbourSpans < id {
				return false
			}
			ns := m.spans[sid]
			n := uint64(ns.endUncompOffset) - lo
			if n > hi-lo {
				n = hi - lo
			}
			if ns.checkState(chunked) {
				rc, err := m.readChunkedSpan(c, ns, compression.Offset(lo-uint64(ns.startUncompOffset)), compression.Offset(n))
				if err != nil {
					return false
				}
				_, err = io.ReadFull(rc, dst[:n])
				rc.Close()
				if err != nil {
					return false
				}
			} else {
				nb, ok := neighbours[sid]
				if !ok {
					nb, ok = m.readLocalSpan(ns)
					if !ok {
						return false
					}
					neighbours[sid] = nb
				}
				off := lo - uint64(ns.startUncompOffset)
				if off+n > uint64(len(nb)) {
					return false
				}
				copy(dst, nb[off:off+n])
			}
			dst = dst[n:]
			lo += n
		}
		return true
	}

	var wg sync.WaitGroup
	var failed atomic.Bool
	var segs []cas.Segment
	var prev uint32
	seen := false
	for i := first; i < last; i++ {
		seg := c.index.Segment(i)
		if seen && seg.Chunk == prev {
			continue
		}
		seen, prev = true, seg.Chunk
		ch := c.index.Chunk(uint64(seg.Chunk))
		if c.store.Has(ch.Digest) {
			continue
		}
		data := make([]byte, ch.Size)
		complete := true
		segs = c.index.ChunkSegments(seg.Chunk, segs[:0])
		for _, sj := range segs {
			if !bytesFor(data[sj.COff:sj.COff+sj.Len], sj.UOff, sj.End()) {
				complete = false
				break
			}
		}
		if !complete {
			commonmetrics.IncOperationCount(commonmetrics.CASChunkDeferredCount, m.layerSha)
			continue
		}
		wg.Add(1)
		err := c.pub.Submit(ch.Digest, data, func(err error) {
			if err != nil {
				failed.Store(true)
			}
			wg.Done()
		})
		if err != nil {
			wg.Done()
			commonmetrics.IncOperationCount(commonmetrics.CASChunkDroppedCount, m.layerSha)
			failed.Store(true)
		} else {
			commonmetrics.IncOperationCount(commonmetrics.CASChunkPublishCount, m.layerSha)
		}
	}
	// Release the span buffer before waiting on disk writes.
	buf, neighbours = nil, nil
	wg.Wait()
	if failed.Load() {
		return
	}
	if m.allChunksResident(c, s) {
		m.releaseSpan(c, s)
	}
	// A chunk straddling into a neighbour may have been the neighbour's last
	// missing piece; give it the chance to release its copy too.
	for _, nid := range []compression.SpanID{id - 1, id + 1} {
		if nid < 0 || int(nid) >= len(m.spans) || nid == id {
			continue
		}
		ns := m.spans[nid]
		if (ns.checkState(uncompressed) || ns.checkState(fetched)) && m.allChunksResident(c, ns) {
			m.releaseSpan(c, ns)
		}
	}
}

// releaseSpan deletes the per-layer copy of a span whose bytes are all held
// by resident (pinned) chunks and marks it chunked.
func (m *SpanManager) releaseSpan(c *casAttachment, s *span) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.checkState(uncompressed) && !s.checkState(fetched) {
		return
	}
	if !m.allChunksResident(c, s) {
		return
	}
	if err := m.cache.Remove(fmt.Sprintf("%d", s.id)); err != nil {
		log.L.WithError(err).Debugf("cas: release span %d", s.id)
		return
	}
	if err := s.setState(chunked); err != nil {
		log.L.WithError(err).Debugf("cas: release span %d", s.id)
		return
	}
	commonmetrics.IncOperationCount(commonmetrics.CASSpanReleasedCount, m.layerSha)
}

// markChunkedIfResident lets the background fetcher skip a span whose chunks
// are all resident. Caller must hold s.mu and have verified state.
func (m *SpanManager) markChunkedIfResident(c *casAttachment, s *span) bool {
	if !m.allChunksResident(c, s) {
		return false
	}
	if err := s.setState(chunked); err != nil {
		return false
	}
	commonmetrics.IncOperationCount(commonmetrics.CASBackgroundFetchSkippedCount, m.layerSha)
	return true
}
