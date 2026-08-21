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
	"crypto/sha256"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// deterministic pseudo-random data with some repeated regions so chunking has
// content-defined boundaries to find.
func makeData(seed int64, n int) []byte {
	r := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	r.Read(b)
	return b
}

func chunkAll(t *testing.T, data []byte) []Chunk {
	t.Helper()
	c := NewChunker(bytes.NewReader(data))
	var out []Chunk
	for {
		ch, err := c.Next()
		if err != nil {
			break
		}
		out = append(out, ch)
	}
	return out
}

func TestChunkerCoversStreamContiguously(t *testing.T) {
	data := makeData(1, 12*1024*1024)
	chunks := chunkAll(t, data)
	if len(chunks) == 0 {
		t.Fatal("no chunks produced")
	}
	var off uint64
	for i, ch := range chunks {
		if ch.Offset != off {
			t.Fatalf("chunk %d offset = %d, want %d (non-contiguous)", i, ch.Offset, off)
		}
		if ch.Length == 0 {
			t.Fatalf("chunk %d has zero length", i)
		}
		// only the last chunk may be below MinChunkSize
		if i < len(chunks)-1 && ch.Length < MinChunkSize {
			t.Fatalf("chunk %d length %d < min %d", i, ch.Length, MinChunkSize)
		}
		if ch.Length > MaxChunkSize {
			t.Fatalf("chunk %d length %d > max %d", i, ch.Length, MaxChunkSize)
		}
		off += uint64(ch.Length)
	}
	if off != uint64(len(data)) {
		t.Fatalf("chunks cover %d bytes, want %d", off, len(data))
	}
}

func TestChunkerDeterministic(t *testing.T) {
	data := makeData(2, 8*1024*1024)
	a := chunkAll(t, data)
	b := chunkAll(t, data)
	if len(a) != len(b) {
		t.Fatalf("chunk counts differ: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("chunk %d differs: %+v vs %+v", i, a[i], b[i])
		}
	}
}

// A single-byte insertion at the front should re-sync boundaries: most chunks
// after the edit should be identical to the unedited stream (shift-resync).
func TestChunkerResyncsAfterInsert(t *testing.T) {
	data := makeData(3, 16*1024*1024)
	edited := append([]byte{0x42}, data...)

	orig := chunkAll(t, data)
	ed := chunkAll(t, edited)

	// Build the set of (content) digests for original chunks.
	origDigests := map[[32]byte]bool{}
	for _, ch := range orig {
		origDigests[sha256.Sum256(data[ch.Offset:ch.Offset+uint64(ch.Length)])] = true
	}
	shared := 0
	for _, ch := range ed {
		d := sha256.Sum256(edited[ch.Offset : ch.Offset+uint64(ch.Length)])
		if origDigests[d] {
			shared++
		}
	}
	// With fixed-size chunking this would be ~0. FastCDC should re-sync and
	// share the large majority of chunks.
	if frac := float64(shared) / float64(len(ed)); frac < 0.7 {
		t.Fatalf("only %.0f%% of chunks shared after 1-byte insert; expected re-sync", frac*100)
	}
}

func TestIndexRoundTrip(t *testing.T) {
	data := makeData(4, 6*1024*1024)
	ra := bytes.NewReader(data)
	entries, err := BuildIndexFromReaderAt(ra, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	var layer, ztoc [32]byte
	layer[0] = 0xaa
	ztoc[0] = 0xbb
	if err := WriteIndex(&buf, layer, ztoc, entries); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "index.bin")
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	idx, err := OpenIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	if idx.Count() != len(entries) {
		t.Fatalf("count = %d, want %d", idx.Count(), len(entries))
	}

	// Lookup a mid-stream range and verify the returned entries actually
	// overlap and are contiguous.
	start := entries[len(entries)/2].Uoff + 10
	end := start + 2*1024*1024
	got := idx.Lookup(start, end)
	if len(got) == 0 {
		t.Fatal("no entries for mid-stream range")
	}
	if got[0].End() <= start {
		t.Fatalf("first entry does not overlap start")
	}
	if got[len(got)-1].Uoff >= end {
		t.Fatalf("last entry does not overlap end")
	}
	for i := 1; i < len(got); i++ {
		if got[i].Uoff != got[i-1].End() {
			t.Fatalf("entries not contiguous at %d", i)
		}
	}
}

func TestStorePublishHasOpen(t *testing.T) {
	s, err := NewStore(StoreConfig{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	payload := []byte("hello content-addressed world")
	sum := sha256.Sum256(payload)
	dg := fmt.Sprintf("%x", sum[:])

	if s.Has(dg) {
		t.Fatal("unexpectedly present before publish")
	}
	if err := s.Publish(dg, payload); err != nil {
		t.Fatal(err)
	}
	if !s.Has(dg) {
		t.Fatal("not present after publish")
	}
	// idempotent
	if err := s.Publish(dg, payload); err != nil {
		t.Fatalf("re-publish failed: %v", err)
	}
	f, err := s.Open(dg)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got := make([]byte, len(payload))
	if _, err := f.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("content mismatch")
	}

	// digest mismatch must be rejected
	if err := s.Publish(dg, []byte("different")); err == nil {
		t.Fatal("expected digest mismatch error")
	}
}

func TestStoreRefUnrefSweep(t *testing.T) {
	s, err := NewStore(StoreConfig{Root: t.TempDir(), TTL: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	payload := []byte("reapable")
	sum := sha256.Sum256(payload)
	dg := fmt.Sprintf("%x", sum[:])
	if err := s.Publish(dg, payload); err != nil {
		t.Fatal(err)
	}
	s.Ref([]string{dg})
	s.Unref([]string{dg}, time.Now())
	// TTL is ~0, so a sweep should reap it.
	s.sweep(time.Now().Add(time.Second))
	if s.Has(dg) {
		t.Fatal("zero-ref chunk survived sweep past TTL")
	}
}
