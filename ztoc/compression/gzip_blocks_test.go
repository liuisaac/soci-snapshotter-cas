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

package compression

import (
	"bytes"
	"compress/gzip"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestGzipBlockBoundariesAndInflate(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	plain := make([]byte, 3<<20)
	// compressible-ish content so deflate emits several blocks with matches
	for i := range plain {
		plain[i] = byte(r.Intn(16)) + 'a'
	}
	var gz bytes.Buffer
	w, _ := gzip.NewWriterLevel(&gz, gzip.BestSpeed)
	w.Write(plain)
	w.Close()
	p := filepath.Join(t.TempDir(), "layer.gz")
	os.WriteFile(p, gz.Bytes(), 0600)

	blocks, err := GzipBlockBoundaries(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) < 4 {
		t.Fatalf("expected several blocks, got %d", len(blocks))
	}
	if blocks[0].Out != 0 {
		t.Fatalf("first block must start at uncompressed 0, got %d", blocks[0].Out)
	}
	comp := gz.Bytes()
	// Inflate every block in isolation, using the preceding plain bytes as
	// the window, and compare.
	for i, b := range blocks {
		endIn := Offset(len(comp))
		endOut := Offset(len(plain))
		if i+1 < len(blocks) {
			endIn, endOut = blocks[i+1].In, blocks[i+1].Out
		}
		start := b.In
		if b.Bits != 0 {
			start--
		}
		dictStart := b.Out - 32768
		if dictStart < 0 {
			dictStart = 0
		}
		got, err := InflateWithDictionary(comp[start:endIn], b.Bits, plain[dictStart:b.Out], int(endOut-b.Out))
		if err != nil {
			t.Fatalf("block %d: %v", i, err)
		}
		if !bytes.Equal(got, plain[b.Out:endOut]) {
			t.Fatalf("block %d: content mismatch", i)
		}
	}
	// Two consecutive blocks in one call.
	if len(blocks) > 2 {
		b := blocks[1]
		start := b.In
		if b.Bits != 0 {
			start--
		}
		endIn, endOut := blocks[3].In, blocks[3].Out
		if len(blocks) == 3 {
			endIn, endOut = Offset(len(comp)), Offset(len(plain))
		}
		got, err := InflateWithDictionary(comp[start:endIn], b.Bits, plain[:b.Out], int(endOut-b.Out))
		if err != nil || !bytes.Equal(got, plain[b.Out:endOut]) {
			t.Fatalf("two-block inflate: %v", err)
		}
	}
	// Wrong window yields wrong bytes or an error, never a silent match.
	b := blocks[len(blocks)/2]
	start := b.In
	if b.Bits != 0 {
		start--
	}
	endOut := Offset(len(plain))
	if len(blocks)/2+1 < len(blocks) {
		endOut = blocks[len(blocks)/2+1].Out
	}
	bad := make([]byte, 32768)
	got, err := InflateWithDictionary(comp[start:], b.Bits, bad, int(endOut-b.Out))
	if err == nil && bytes.Equal(got, plain[b.Out:endOut]) {
		t.Fatal("inflate with a wrong window must not reproduce the block")
	}

	// multi-member file is refused
	var two bytes.Buffer
	two.Write(gz.Bytes())
	two.Write(gz.Bytes())
	p2 := filepath.Join(t.TempDir(), "two.gz")
	os.WriteFile(p2, two.Bytes(), 0600)
	if _, err := GzipBlockBoundaries(p2); err != ErrMultiMemberGzip {
		t.Fatalf("expected ErrMultiMemberGzip, got %v", err)
	}
}
