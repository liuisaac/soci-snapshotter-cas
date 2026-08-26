// Package runtime overlays a semantic content cache on an ordinary ReaderAt
// such as SOCI's decompressed span path.
package runtime

import (
	"fmt"
	"math"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
)

// LookupSource is implemented by index.Reader and simple test indexes.
type LookupSource interface {
	Lookup(start, end uint64) []index.Entry
}

type lookupIntoSource interface {
	LookupInto(dst []index.Entry, start, end uint64) []index.Entry
}

// SegmentKind identifies a local-CAS attempt or an ordinary backing read.
type SegmentKind uint8

const (
	SegmentBacking SegmentKind = iota
	SegmentCAS
)

// Segment is one contiguous part of a requested absolute uncompressed range.
type Segment struct {
	Kind   SegmentKind
	Start  uint64
	Length uint64
	Entry  index.Entry // populated for SegmentCAS
}

func (s Segment) End() uint64 { return s.Start + s.Length }

// Plan partitions [start,start+length) into sparse index hits and fallback gaps.
func Plan(src LookupSource, start uint64, length uint64) ([]Segment, error) {
	return PlanInto(nil, nil, src, start, length)
}

// PlanInto is the allocation-reduced form of Plan. segmentBuf and entryBuf are
// caller-owned scratch slices and may be reused across reads.
func PlanInto(segmentBuf []Segment, entryBuf []index.Entry, src LookupSource, start uint64, length uint64) ([]Segment, error) {
	segmentBuf = segmentBuf[:0]
	if length == 0 {
		return segmentBuf, nil
	}
	if start > math.MaxUint64-length {
		return nil, fmt.Errorf("runtime: range overflow")
	}
	end := start + length
	var entries []index.Entry
	if fast, ok := src.(lookupIntoSource); ok {
		entries = fast.LookupInto(entryBuf, start, end)
	} else {
		entries = src.Lookup(start, end)
	}
	cursor := start
	for _, e := range entries {
		if e.End() <= cursor || e.AbsoluteOffset >= end {
			continue
		}
		if e.AbsoluteOffset > cursor {
			gapEnd := min64(e.AbsoluteOffset, end)
			segmentBuf = append(segmentBuf, Segment{Kind: SegmentBacking, Start: cursor, Length: gapEnd - cursor})
			cursor = gapEnd
		}
		if cursor >= end {
			break
		}
		segStart := max64(cursor, e.AbsoluteOffset)
		segEnd := min64(end, e.End())
		if segEnd > segStart {
			segmentBuf = append(segmentBuf, Segment{Kind: SegmentCAS, Start: segStart, Length: segEnd - segStart, Entry: e})
			cursor = segEnd
		}
	}
	if cursor < end {
		segmentBuf = append(segmentBuf, Segment{Kind: SegmentBacking, Start: cursor, Length: end - cursor})
	}
	return segmentBuf, nil
}

func min64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}
func max64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
