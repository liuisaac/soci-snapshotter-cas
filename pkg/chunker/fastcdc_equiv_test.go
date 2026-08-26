package chunker

import (
	"bytes"
	"crypto/sha256"
	"io"
	"reflect"
	"testing"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
)

func referenceChunks(t *testing.T, data []byte, cfg Config) []Chunk {
	t.Helper()
	var scan boundaryScanner = newFastScanner(cfg)
	buf := make([]byte, 256*KiB)
	r := bytes.NewReader(data)
	remaining := int64(len(data))
	h := sha256.New()
	var chunks []Chunk
	var chunkStart int64
	for remaining > 0 {
		want := len(buf)
		if int64(want) > remaining {
			want = int(remaining)
		}
		n, err := io.ReadFull(r, buf[:want])
		if err != nil {
			t.Fatal(err)
		}
		remaining -= int64(n)
		segmentStart := 0
		for i, b := range buf[:n] {
			flags, cut := scan.Push(b)
			if !cut {
				continue
			}
			_, _ = h.Write(buf[segmentStart : i+1])
			chunks = append(chunks, Chunk{Offset: chunkStart, Length: scan.Length(), Digest: digest.FromHash(h), Flags: flags})
			chunkStart += int64(scan.Length())
			h.Reset()
			scan.Reset()
			segmentStart = i + 1
		}
		if segmentStart < n {
			_, _ = h.Write(buf[segmentStart:n])
		}
	}
	if scan.Length() > 0 {
		chunks = append(chunks, Chunk{Offset: chunkStart, Length: scan.Length(), Digest: digest.FromHash(h), Flags: scan.BaseFlag() | FlagTail})
	}
	return chunks
}

func TestOptimizedFastCDCMatchesReference(t *testing.T) {
	cfg := DefaultConfig()
	inputs := [][]byte{
		deterministicBytes(17*MiB+12345, 1),
		bytes.Repeat([]byte{0}, 9*MiB+7),
		bytes.Repeat([]byte("abc123"), 2*MiB),
	}
	for i, data := range inputs {
		want := referenceChunks(t, data, cfg)
		var got []Chunk
		_, err := Process(bytes.NewReader(data), int64(len(data)), cfg, func(c Chunk) error { got = append(got, c); return nil })
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("case %d optimized/reference mismatch\n got=%v\nwant=%v", i, got, want)
		}
	}
}
