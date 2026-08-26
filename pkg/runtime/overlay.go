package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/store"
)

// Config connects one mounted layer's index to a trust-domain cache and its
// ordinary SOCI fallback reader.
type Config struct {
	Index     LookupSource
	Store     *store.Store
	Namespace string
	Backing   io.ReaderAt

	// PopulateFullReads publishes a missing chunk only when the application
	// already requested the complete chunk. It never completes a partial chunk
	// by issuing additional backing reads.
	PopulateFullReads bool

	// Publisher optionally moves cache verification/publication off the
	// foreground read path. Nil preserves synchronous publication.
	Publisher *Publisher
}

// Metrics are monotonic process-local counters.
type Metrics struct {
	CacheHits        uint64
	CacheMisses      uint64
	CacheBytes       uint64
	BackingBytes     uint64
	BackingReads     uint64
	PublishedChunks  uint64
	QueuedChunks     uint64
	DroppedPublishes uint64
	CorruptFallbacks uint64
}

// Overlay serves warm chunks locally and all gaps/misses through Backing.
type Overlay struct {
	cfg Config

	segmentPool sync.Pool
	entryPool   sync.Pool

	cacheHits        atomic.Uint64
	cacheMisses      atomic.Uint64
	cacheBytes       atomic.Uint64
	backingBytes     atomic.Uint64
	backingReads     atomic.Uint64
	published        atomic.Uint64
	queued           atomic.Uint64
	dropped          atomic.Uint64
	corruptFallbacks atomic.Uint64
}

func New(cfg Config) (*Overlay, error) {
	if cfg.Index == nil || cfg.Store == nil || cfg.Backing == nil {
		return nil, errors.New("runtime: index, store, and backing reader are required")
	}
	if cfg.Namespace == "" {
		return nil, errors.New("runtime: namespace is required")
	}
	o := &Overlay{cfg: cfg}
	o.segmentPool.New = func() any { return make([]Segment, 0, 16) }
	o.entryPool.New = func() any { return make([]index.Entry, 0, 16) }
	return o, nil
}

// ReadAt implements io.ReaderAt over absolute offsets in the uncompressed tar
// stream. Adjacent cache misses and sparse gaps are coalesced into one backing
// read. A cache failure is never a data failure: it falls back to Backing.
func (o *Overlay) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("runtime: negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(off) > math.MaxUint64-uint64(len(p)) {
		return 0, fmt.Errorf("runtime: range overflow")
	}

	segmentBuf := o.segmentPool.Get().([]Segment)[:0]
	entryBuf := o.entryPool.Get().([]index.Entry)[:0]
	segments, err := PlanInto(segmentBuf, entryBuf, o.cfg.Index, uint64(off), uint64(len(p)))
	if err != nil {
		o.segmentPool.Put(segmentBuf[:0])
		o.entryPool.Put(entryBuf[:0])
		return 0, err
	}
	defer func() {
		o.segmentPool.Put(segments[:0])
		o.entryPool.Put(entryBuf[:0])
	}()

	total := 0
	for i := 0; i < len(segments); {
		segment := segments[i]
		if segment.Kind == SegmentCAS && o.cfg.Store.Has(o.cfg.Namespace, segment.Entry.Digest) {
			dstStart := int(segment.Start - uint64(off))
			dst := p[dstStart : dstStart+int(segment.Length)]
			if o.readCAS(dst, segment) {
				total += len(dst)
				i++
				continue
			}
		} else if segment.Kind == SegmentCAS {
			o.cacheMisses.Add(1)
		}

		// The current segment requires backing. Extend through every adjacent
		// gap or definitely-absent CAS object, stopping before a resident one.
		batchStart := segment.Start
		batchEnd := segment.End()
		j := i + 1
		for j < len(segments) && segments[j].Start == batchEnd {
			next := segments[j]
			if next.Kind == SegmentCAS && o.cfg.Store.Has(o.cfg.Namespace, next.Entry.Digest) {
				break
			}
			if next.Kind == SegmentCAS {
				o.cacheMisses.Add(1)
			}
			batchEnd = next.End()
			j++
		}

		dstStart := int(batchStart - uint64(off))
		dst := p[dstStart : dstStart+int(batchEnd-batchStart)]
		n, readErr := o.cfg.Backing.ReadAt(dst, int64(batchStart))
		total += n
		o.backingBytes.Add(uint64(n))
		o.backingReads.Add(1)
		if readErr != nil {
			return total, readErr
		}
		if n != len(dst) {
			return total, io.ErrUnexpectedEOF
		}

		if o.cfg.PopulateFullReads {
			for k := i; k < j; k++ {
				candidate := segments[k]
				if candidate.Kind != SegmentCAS || candidate.Start != candidate.Entry.AbsoluteOffset || candidate.Length != uint64(candidate.Entry.Length) {
					continue
				}
				start := int(candidate.Start - batchStart)
				o.publish(candidate.Entry, dst[start:start+int(candidate.Length)])
			}
		}
		i = j
	}
	return total, nil
}

func (o *Overlay) readCAS(dst []byte, segment Segment) bool {
	obj, err := o.cfg.Store.OpenObject(o.cfg.Namespace, segment.Entry.Digest)
	if err != nil {
		o.cacheMisses.Add(1)
		if errors.Is(err, store.ErrCorrupt) {
			o.corruptFallbacks.Add(1)
		}
		return false
	}
	if obj.Size() != int64(segment.Entry.Length) {
		_ = obj.Close()
		o.cacheMisses.Add(1)
		o.corruptFallbacks.Add(1)
		return false
	}
	chunkOffset := int64(segment.Start - segment.Entry.AbsoluteOffset)
	n, readErr := obj.ReadAt(dst, chunkOffset)
	_ = obj.Close()
	if readErr != nil || n != len(dst) {
		_ = o.cfg.Store.Delete(o.cfg.Namespace, segment.Entry.Digest)
		o.cacheMisses.Add(1)
		o.corruptFallbacks.Add(1)
		return false
	}
	o.cacheHits.Add(1)
	o.cacheBytes.Add(uint64(n))
	return true
}

func (o *Overlay) publish(e index.Entry, data []byte) {
	if o.cfg.Store.Has(o.cfg.Namespace, e.Digest) {
		return
	}
	if o.cfg.Publisher != nil {
		before := o.cfg.Publisher.Snapshot().Dropped
		if o.cfg.Publisher.Submit(o.cfg.Namespace, e.Digest, data) {
			o.queued.Add(1)
			return
		}
		if o.cfg.Publisher.Snapshot().Dropped > before {
			o.dropped.Add(1)
		}
		return
	}
	if err := o.cfg.Store.Put(context.Background(), o.cfg.Namespace, e.Digest, bytes.NewReader(data), int64(len(data))); err == nil {
		o.published.Add(1)
	}
}

// ObserveAvailable publishes every indexed chunk fully contained in data. SOCI
// should call this with bytes it has already inflated for demand; this method
// never fetches or completes an edge-straddling chunk.
func (o *Overlay) ObserveAvailable(ctx context.Context, absoluteStart uint64, data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	end := absoluteStart + uint64(len(data))
	if end < absoluteStart {
		return 0, fmt.Errorf("runtime: available range overflow")
	}
	entries := o.cfg.Index.Lookup(absoluteStart, end)
	accepted := 0
	for _, e := range entries {
		if e.AbsoluteOffset < absoluteStart || e.End() > end || o.cfg.Store.Has(o.cfg.Namespace, e.Digest) {
			continue
		}
		start := int(e.AbsoluteOffset - absoluteStart)
		chunkBytes := data[start : start+int(e.Length)]
		if o.cfg.Publisher != nil {
			if o.cfg.Publisher.Submit(o.cfg.Namespace, e.Digest, chunkBytes) {
				accepted++
				o.queued.Add(1)
			}
			continue
		}
		if err := o.cfg.Store.Put(ctx, o.cfg.Namespace, e.Digest, bytes.NewReader(chunkBytes), int64(len(chunkBytes))); err != nil {
			if errors.Is(err, store.ErrQuota) {
				continue
			}
			return accepted, err
		}
		accepted++
		o.published.Add(1)
	}
	return accepted, nil
}

func (o *Overlay) Snapshot() Metrics {
	metrics := Metrics{
		CacheHits: o.cacheHits.Load(), CacheMisses: o.cacheMisses.Load(),
		CacheBytes: o.cacheBytes.Load(), BackingBytes: o.backingBytes.Load(),
		BackingReads: o.backingReads.Load(), PublishedChunks: o.published.Load(),
		QueuedChunks: o.queued.Load(), DroppedPublishes: o.dropped.Load(),
		CorruptFallbacks: o.corruptFallbacks.Load(),
	}
	if o.cfg.Publisher != nil {
		metrics.PublishedChunks += o.cfg.Publisher.Snapshot().Published
	}
	return metrics
}

// VerifyBinding refuses an index artifact attached to a different layer or
// zTOC. A zero expected digest disables that particular check.
func VerifyBinding(idx *index.Reader, layer, ztoc [32]byte) error {
	if layer != ([32]byte{}) && idx.LayerDigest() != layer {
		return errors.New("runtime: CAS index layer digest mismatch")
	}
	if ztoc != ([32]byte{}) && idx.ZTOCDigest() != ztoc {
		return errors.New("runtime: CAS index zTOC digest mismatch")
	}
	return nil
}

var _ io.ReaderAt = (*Overlay)(nil)
