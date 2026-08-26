package chunker

import (
	"bytes"
	"crypto/sha256"
	"io"
	"testing"
)

var performanceData = deterministicBytes(32*MiB, 0x123456789abcdef0)

func deterministicBytes(n int, seed uint64) []byte {
	out := make([]byte, n)
	x := seed
	for i := range out {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		out[i] = byte(x)
	}
	return out
}

// processReference preserves the v0.1 hot path: one interface-dispatched Push
// for every input byte and a newly allocated 256 KiB buffer per file.
func processReference(r io.Reader, size int64, cfg Config) error {
	var scan boundaryScanner = newFastScanner(cfg)
	buf := make([]byte, 256*KiB)
	remaining := size
	h := sha256.New()
	for remaining > 0 {
		want := len(buf)
		if int64(want) > remaining {
			want = int(remaining)
		}
		n, err := io.ReadFull(r, buf[:want])
		if err != nil {
			return err
		}
		remaining -= int64(n)
		segmentStart := 0
		for i, b := range buf[:n] {
			_, cut := scan.Push(b)
			if !cut {
				continue
			}
			_, _ = h.Write(buf[segmentStart : i+1])
			_ = h.Sum(nil)
			h.Reset()
			scan.Reset()
			segmentStart = i + 1
		}
		if segmentStart < n {
			_, _ = h.Write(buf[segmentStart:n])
		}
	}
	if scan.Length() > 0 {
		_ = h.Sum(nil)
	}
	return nil
}

func BenchmarkFastCDCReferenceV01(b *testing.B) {
	cfg := DefaultConfig()
	b.SetBytes(int64(len(performanceData)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := processReference(bytes.NewReader(performanceData), int64(len(performanceData)), cfg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFastCDCOptimized(b *testing.B) {
	cfg := DefaultConfig()
	b.SetBytes(int64(len(performanceData)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Process(bytes.NewReader(performanceData), int64(len(performanceData)), cfg, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProductionProfiles(b *testing.B) {
	profiles := []struct {
		name string
		cfg  Config
	}{
		{"fastcdc-256k", Config{Algorithm: AlgorithmFastCDC, Min: 64 * KiB, Target: 256 * KiB, Rescue: 512 * KiB, Max: 1 * MiB, StrictSequence: 10, LooseSequence: 9, RescueGearBits: 18, FastNormalization: 2}},
		{"fastcdc-512k", DefaultConfig()},
		{"fastcdc-1m", Config{Algorithm: AlgorithmFastCDC, Min: 256 * KiB, Target: 1 * MiB, Rescue: 2 * MiB, Max: 4 * MiB, StrictSequence: 10, LooseSequence: 9, RescueGearBits: 18, FastNormalization: 2}},
		{"nseq-1m", NSeqConfig()},
		{"fixed-512k", ConfigForAlgorithm(AlgorithmFixed)},
	}
	for _, profile := range profiles {
		b.Run(profile.name, func(b *testing.B) {
			b.SetBytes(int64(len(performanceData)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := Process(bytes.NewReader(performanceData), int64(len(performanceData)), profile.cfg, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
