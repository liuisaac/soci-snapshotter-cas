// Package chunker implements file-scoped fixed, FastCDC, and sequence-first
// content-defined chunking. It computes SHA-256 in the same streaming pass that
// discovers boundaries.
package chunker

import (
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"sync"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
)

// Flags describe how a chunk boundary was selected.
type Flags uint32

const (
	FlagWholeFile Flags = 1 << iota
	FlagFixed
	FlagFastCDC
	FlagNSeq
	FlagSequenceStrict
	FlagSequenceLoose
	FlagGearRescue
	FlagForcedMaximum
	FlagTail
)

// Chunk is a content-addressed range relative to the beginning of one regular
// file payload.
type Chunk struct {
	Offset int64
	Length int
	Digest digest.Digest
	Flags  Flags
}

// End returns the exclusive file-relative end offset.
func (c Chunk) End() int64 { return c.Offset + int64(c.Length) }

// EmitFunc receives chunks in ascending, non-overlapping order.
type EmitFunc func(Chunk) error

// Stats summarizes one chunking run.
type Stats struct {
	Bytes         int64
	Chunks        int64
	SequenceCuts  int64
	GearCuts      int64
	ForcedCuts    int64
	TailCuts      int64
	WholeFileCuts int64
}

// Average returns the mean chunk length, or zero for an empty stream.
func (s Stats) Average() float64 {
	if s.Chunks == 0 {
		return 0
	}
	return float64(s.Bytes) / float64(s.Chunks)
}

const streamBufferSize = 1 * MiB

var streamBufferPool = sync.Pool{New: func() any {
	b := make([]byte, streamBufferSize)
	return &b
}}

// ProcessWhole hashes exactly size bytes and emits one whole-file chunk.
func ProcessWhole(r io.Reader, size int64, emit EmitFunc) (Stats, error) {
	if size < 0 {
		return Stats{}, fmt.Errorf("chunker: negative file size %d", size)
	}
	if size == 0 {
		return Stats{}, nil
	}
	bp := streamBufferPool.Get().(*[]byte)
	buf := *bp
	defer streamBufferPool.Put(bp)

	h := sha256.New()
	n, err := io.CopyBuffer(h, io.LimitReader(r, size), buf)
	if err != nil {
		return Stats{}, fmt.Errorf("chunker: whole-file read %d of %d bytes: %w", n, size, err)
	}
	if n != size {
		return Stats{}, fmt.Errorf("chunker: whole-file read %d of %d bytes: %w", n, size, io.ErrUnexpectedEOF)
	}
	ch := Chunk{Offset: 0, Length: int(size), Digest: digest.FromHash(h), Flags: FlagWholeFile}
	if emit != nil {
		if err := emit(ch); err != nil {
			return Stats{}, err
		}
	}
	return Stats{Bytes: size, Chunks: 1, WholeFileCuts: 1}, nil
}

// Process hashes and chunks exactly size bytes from r in a single streaming
// pass. Algorithm dispatch occurs once per file; the hot per-byte loops are
// concrete and inlineable rather than interface-dispatched.
func Process(r io.Reader, size int64, cfg Config, emit EmitFunc) (Stats, error) {
	if err := cfg.Validate(); err != nil {
		return Stats{}, err
	}
	if size < 0 {
		return Stats{}, fmt.Errorf("chunker: negative stream size %d", size)
	}
	if size == 0 {
		return Stats{}, nil
	}
	switch cfg.Algorithm {
	case AlgorithmFastCDC:
		return processFastCDC(r, size, cfg, emit)
	case AlgorithmFixed:
		return processFixed(r, size, cfg, emit)
	case AlgorithmNSeq:
		return processNSeq(r, size, cfg, emit)
	default:
		return Stats{}, fmt.Errorf("chunker: unsupported algorithm %q", cfg.Algorithm)
	}
}

func processFastCDC(r io.Reader, size int64, cfg Config, emit EmitFunc) (Stats, error) {
	bp := streamBufferPool.Get().(*[]byte)
	buf := *bp
	defer streamBufferPool.Put(bp)

	bits := floorLog2(cfg.Target)
	strictMask := highMask(bits + cfg.FastNormalization)
	looseBits := uint(1)
	if bits > cfg.FastNormalization {
		looseBits = bits - cfg.FastNormalization
	}
	looseMask := highMask(looseBits)

	var stats Stats
	var chunkStart int64
	chunkLen := 0
	var fp uint64
	h := sha256.New()
	remaining := size

	for remaining > 0 {
		want := len(buf)
		if int64(want) > remaining {
			want = int(remaining)
		}
		n, err := io.ReadFull(r, buf[:want])
		if err != nil {
			return stats, fmt.Errorf("chunker: read %d-byte file at offset %d: %w", size, size-remaining+int64(n), err)
		}
		remaining -= int64(n)

		segmentStart := 0
		i := 0
		for i < n {
			// FastCDC ignores candidate positions before Min. Skip directly to
			// Min-1, then evaluate the byte that reaches Min.
			if chunkLen < cfg.Min-1 {
				take := cfg.Min - 1 - chunkLen
				if take > n-i {
					take = n - i
				}
				chunkLen += take
				i += take
				if i == n {
					break
				}
			}

			cutFlags := Flags(0)
			// Strict normalized region: lengths Min through Target-1.
			if chunkLen < cfg.Target-1 {
				take := cfg.Target - 1 - chunkLen
				if take > n-i {
					take = n - i
				}
				consumed, nextFP, found := scanGear(buf[i:i+take], fp, strictMask)
				fp = nextFP
				chunkLen += consumed
				i += consumed
				if found {
					cutFlags = FlagFastCDC
				}
				if cutFlags == 0 && i == n {
					break
				}
			}

			// Loose normalized region: lengths Target through Max-1.
			if cutFlags == 0 && chunkLen < cfg.Max-1 {
				take := cfg.Max - 1 - chunkLen
				if take > n-i {
					take = n - i
				}
				consumed, nextFP, found := scanGear(buf[i:i+take], fp, looseMask)
				fp = nextFP
				chunkLen += consumed
				i += consumed
				if found {
					cutFlags = FlagFastCDC
				}
				if cutFlags == 0 && i == n {
					break
				}
			}

			// The Max-th byte is consumed but not fingerprinted, matching the
			// reference scanner's forced-boundary ordering.
			if cutFlags == 0 && chunkLen == cfg.Max-1 && i < n {
				chunkLen++
				i++
				cutFlags = FlagFastCDC | FlagForcedMaximum
			}
			if cutFlags == 0 {
				continue
			}
			if _, err := h.Write(buf[segmentStart:i]); err != nil {
				return stats, err
			}
			if err := emitChunk(emit, &stats, h, chunkStart, chunkLen, cutFlags); err != nil {
				return stats, err
			}
			chunkStart += int64(chunkLen)
			chunkLen = 0
			fp = 0
			segmentStart = i
			h.Reset()
		}
		if segmentStart < n {
			if _, err := h.Write(buf[segmentStart:n]); err != nil {
				return stats, err
			}
		}
	}
	if chunkLen > 0 {
		if err := emitChunk(emit, &stats, h, chunkStart, chunkLen, FlagFastCDC|FlagTail); err != nil {
			return stats, err
		}
	}
	return finishStats(stats, size)
}

// scanGear searches one normalization region. Four independent boundary tests
// are unrolled per loop iteration to reduce loop-control overhead while
// retaining exact byte-for-byte FastCDC boundaries.
func scanGear(data []byte, fp uint64, mask uint64) (consumed int, next uint64, found bool) {
	i := 0
	for i+4 <= len(data) {
		fp = (fp << 1) + gearTable[data[i]]
		if fp&mask == 0 {
			return i + 1, fp, true
		}
		fp = (fp << 1) + gearTable[data[i+1]]
		if fp&mask == 0 {
			return i + 2, fp, true
		}
		fp = (fp << 1) + gearTable[data[i+2]]
		if fp&mask == 0 {
			return i + 3, fp, true
		}
		fp = (fp << 1) + gearTable[data[i+3]]
		if fp&mask == 0 {
			return i + 4, fp, true
		}
		i += 4
	}
	for i < len(data) {
		fp = (fp << 1) + gearTable[data[i]]
		i++
		if fp&mask == 0 {
			return i, fp, true
		}
	}
	return len(data), fp, false
}

func processFixed(r io.Reader, size int64, cfg Config, emit EmitFunc) (Stats, error) {
	bp := streamBufferPool.Get().(*[]byte)
	buf := *bp
	defer streamBufferPool.Put(bp)

	var stats Stats
	var chunkStart int64
	chunkLen := 0
	h := sha256.New()
	remaining := size
	for remaining > 0 {
		want := len(buf)
		if int64(want) > remaining {
			want = int(remaining)
		}
		n, err := io.ReadFull(r, buf[:want])
		if err != nil {
			return stats, fmt.Errorf("chunker: read %d-byte file at offset %d: %w", size, size-remaining+int64(n), err)
		}
		remaining -= int64(n)
		i := 0
		for i < n {
			need := cfg.Target - chunkLen
			take := n - i
			if take > need {
				take = need
			}
			if _, err := h.Write(buf[i : i+take]); err != nil {
				return stats, err
			}
			i += take
			chunkLen += take
			if chunkLen != cfg.Target {
				continue
			}
			if err := emitChunk(emit, &stats, h, chunkStart, chunkLen, FlagFixed); err != nil {
				return stats, err
			}
			chunkStart += int64(chunkLen)
			chunkLen = 0
			h.Reset()
		}
	}
	if chunkLen > 0 {
		if err := emitChunk(emit, &stats, h, chunkStart, chunkLen, FlagFixed|FlagTail); err != nil {
			return stats, err
		}
	}
	return finishStats(stats, size)
}

func processNSeq(r io.Reader, size int64, cfg Config, emit EmitFunc) (Stats, error) {
	bp := streamBufferPool.Get().(*[]byte)
	buf := *bp
	defer streamBufferPool.Put(bp)

	scan := newNSeqScanner(cfg)
	var stats Stats
	var chunkStart int64
	h := sha256.New()
	remaining := size
	for remaining > 0 {
		want := len(buf)
		if int64(want) > remaining {
			want = int(remaining)
		}
		n, err := io.ReadFull(r, buf[:want])
		if err != nil {
			return stats, fmt.Errorf("chunker: read %d-byte file at offset %d: %w", size, size-remaining+int64(n), err)
		}
		remaining -= int64(n)
		segmentStart := 0
		for i := 0; i < n; i++ {
			flags, cut := scan.Push(buf[i])
			if !cut {
				continue
			}
			if _, err := h.Write(buf[segmentStart : i+1]); err != nil {
				return stats, err
			}
			length := scan.Length()
			if err := emitChunk(emit, &stats, h, chunkStart, length, flags); err != nil {
				return stats, err
			}
			chunkStart += int64(length)
			segmentStart = i + 1
			h.Reset()
			scan.Reset()
		}
		if segmentStart < n {
			if _, err := h.Write(buf[segmentStart:n]); err != nil {
				return stats, err
			}
		}
	}
	if scan.Length() > 0 {
		if err := emitChunk(emit, &stats, h, chunkStart, scan.Length(), FlagNSeq|FlagTail); err != nil {
			return stats, err
		}
	}
	return finishStats(stats, size)
}

func emitChunk(emit EmitFunc, stats *Stats, h hash.Hash, offset int64, length int, flags Flags) error {
	ch := Chunk{Offset: offset, Length: length, Digest: digest.FromHash(h), Flags: flags}
	if emit != nil {
		if err := emit(ch); err != nil {
			return err
		}
	}
	updateStats(stats, ch)
	return nil
}

func finishStats(stats Stats, size int64) (Stats, error) {
	if stats.Bytes != size {
		return stats, fmt.Errorf("chunker: internal byte accounting mismatch: emitted %d, consumed %d", stats.Bytes, size)
	}
	return stats, nil
}

func updateStats(s *Stats, c Chunk) {
	s.Bytes += int64(c.Length)
	s.Chunks++
	if c.Flags&FlagWholeFile != 0 {
		s.WholeFileCuts++
	}
	if c.Flags&(FlagSequenceStrict|FlagSequenceLoose) != 0 {
		s.SequenceCuts++
	}
	if c.Flags&FlagGearRescue != 0 {
		s.GearCuts++
	}
	if c.Flags&FlagForcedMaximum != 0 {
		s.ForcedCuts++
	}
	if c.Flags&FlagTail != 0 {
		s.TailCuts++
	}
}

type boundaryScanner interface {
	Push(byte) (Flags, bool)
	Length() int
	BaseFlag() Flags
	Reset()
}
