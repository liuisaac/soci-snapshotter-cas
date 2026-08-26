package chunker_test

import (
	"bytes"
	"testing"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/internal/testutil"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/chunker"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
)

func collect(t *testing.T, data []byte, cfg chunker.Config) ([]chunker.Chunk, chunker.Stats) {
	t.Helper()
	var chunks []chunker.Chunk
	stats, err := chunker.Process(bytes.NewReader(data), int64(len(data)), cfg, func(c chunker.Chunk) error {
		chunks = append(chunks, c)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return chunks, stats
}

func TestNSeqBoundsAndDigest(t *testing.T) {
	cfg := chunker.NSeqConfig()
	data := testutil.RandomBytes(64*chunker.MiB, 7)
	chunks, stats := collect(t, data, cfg)
	if len(chunks) < 40 || len(chunks) > 90 {
		t.Fatalf("unexpected chunk count %d, average %.1f", len(chunks), stats.Average())
	}
	for i, c := range chunks {
		if c.Length > cfg.Max {
			t.Fatalf("chunk %d exceeds max: %d", i, c.Length)
		}
		if i != len(chunks)-1 && c.Length < cfg.Min {
			t.Fatalf("non-tail chunk %d below min: %d", i, c.Length)
		}
		got := digest.Sum(data[c.Offset:c.End()])
		if got != c.Digest {
			t.Fatalf("chunk %d digest mismatch", i)
		}
	}
	if stats.Bytes != int64(len(data)) {
		t.Fatalf("emitted %d bytes, want %d", stats.Bytes, len(data))
	}
	if stats.Average() < 700*chunker.KiB || stats.Average() > 1400*chunker.KiB {
		t.Fatalf("average chunk size %.0f outside expected range", stats.Average())
	}
}

func TestNSeqResynchronizesAfterInsertion(t *testing.T) {
	cfg := chunker.NSeqConfig()
	base := testutil.RandomBytes(48*chunker.MiB, 11)
	insertAt := 3*chunker.MiB + 123
	modified := make([]byte, 0, len(base)+1)
	modified = append(modified, base[:insertAt]...)
	modified = append(modified, 0x42)
	modified = append(modified, base[insertAt:]...)

	before, _ := collect(t, base, cfg)
	after, _ := collect(t, modified, cfg)
	set := make(map[digest.Digest]struct{}, len(before))
	for _, c := range before {
		set[c.Digest] = struct{}{}
	}
	matches := 0
	for _, c := range after {
		if _, ok := set[c.Digest]; ok {
			matches++
		}
	}
	if matches < len(before)*3/4 {
		t.Fatalf("only %d/%d original chunks survived insertion", matches, len(before))
	}
}

func TestLowEntropyAlwaysBounded(t *testing.T) {
	cfg := chunker.NSeqConfig()
	data := make([]byte, 13*chunker.MiB)
	chunks, _ := collect(t, data, cfg)
	for i, c := range chunks {
		if c.Length > cfg.Max {
			t.Fatalf("chunk %d exceeds max: %d", i, c.Length)
		}
	}
	if len(chunks) < 4 {
		t.Fatalf("expected forced/rescue cuts, got %d chunks", len(chunks))
	}
}

func TestAlgorithmsCoverInput(t *testing.T) {
	data := testutil.RandomBytes(10*chunker.MiB+123, 17)
	for _, algorithm := range []chunker.Algorithm{chunker.AlgorithmNSeq, chunker.AlgorithmFastCDC, chunker.AlgorithmFixed} {
		t.Run(string(algorithm), func(t *testing.T) {
			cfg := chunker.DefaultConfig()
			cfg.Algorithm = algorithm
			chunks, stats := collect(t, data, cfg)
			var next int64
			for _, c := range chunks {
				if c.Offset != next {
					t.Fatalf("gap/overlap at %d, got %d", next, c.Offset)
				}
				next = c.End()
			}
			if next != int64(len(data)) || stats.Bytes != int64(len(data)) {
				t.Fatalf("coverage %d/%d", next, len(data))
			}
		})
	}
}

func TestWholeFile(t *testing.T) {
	data := []byte("semantic payload")
	var got chunker.Chunk
	stats, err := chunker.ProcessWhole(bytes.NewReader(data), int64(len(data)), func(c chunker.Chunk) error { got = c; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if got.Digest != digest.Sum(data) || got.Flags&chunker.FlagWholeFile == 0 || stats.Chunks != 1 {
		t.Fatalf("unexpected whole-file result: %+v %+v", got, stats)
	}
}
