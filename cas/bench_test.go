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
	"math/rand"
	"os"
	"testing"
)

// buildPass mimics the build-side cost: chunk the stream and sha256 each chunk.
func buildPass(data []byte) []Entry {
	entries, _ := BuildIndexFromReaderAt(bytes.NewReader(data), int64(len(data)))
	return entries
}

// BenchmarkBuildPass measures CPU/throughput of the second-inflate CAS pass
// (FastCDC boundary search + per-chunk sha256). This is the build-time cost.
func BenchmarkBuildPass(b *testing.B) {
	data := makeData(11, 64*1024*1024)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = buildPass(data)
	}
}

// BenchmarkLookup measures the read-path index lookup: allocs here matter for
// RAM-neutrality (the index itself is mmap'd, off-heap).
func BenchmarkLookup(b *testing.B) {
	data := makeData(12, 64*1024*1024)
	entries := buildPass(data)
	var buf bytes.Buffer
	var l, z [32]byte
	if err := WriteIndex(&buf, l, z, entries); err != nil {
		b.Fatal(err)
	}
	path := b.TempDir() + "/idx.bin"
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		b.Fatal(err)
	}
	idx, err := OpenIndex(path)
	if err != nil {
		b.Fatal(err)
	}
	defer idx.Close()

	total := entries[len(entries)-1].End()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// random 2 MiB window
		start := uint64(rand.Int63n(int64(total - 2*1024*1024)))
		_ = idx.Lookup(start, start+2*1024*1024)
	}
}

// editVariant simulates a new image layer built from an old one: a byte inserted
// near the front (shifts everything) plus a modified region in the middle.
func editVariant(data []byte) []byte {
	out := make([]byte, 0, len(data)+1)
	out = append(out, 0x42) // 1-byte insert at front -> global shift
	out = append(out, data[:len(data)/2]...)
	mid := make([]byte, 4096) // 4 KiB of changed bytes mid-stream
	for i := range mid {
		mid[i] = byte(i * 7)
	}
	out = append(out, mid...)
	out = append(out, data[len(data)/2:]...)
	return out
}

// TestDedupRatio quantifies the disk/network saving (the ranked #2 goal):
// how many bytes a node must fetch/store for layer v2 when it already holds v1,
// under FastCDC (CAS) vs fixed-size chunking (naive baseline).
func TestDedupRatio(t *testing.T) {
	v1 := makeData(21, 48*1024*1024)
	v2 := editVariant(v1)

	// --- FastCDC / CAS ---
	e1 := buildPass(v1)
	e2 := buildPass(v2)
	have := map[[32]byte]int{} // digest -> chunk length
	for _, e := range e1 {
		have[e.Digest] = int(e.Length)
	}
	var cdcNew, cdcTotal int
	for _, e := range e2 {
		cdcTotal += int(e.Length)
		if _, ok := have[e.Digest]; !ok {
			cdcNew += int(e.Length)
		}
	}

	// --- Fixed-size baseline (AvgChunkSize windows) ---
	fixed := func(d []byte) map[[32]byte]bool {
		m := map[[32]byte]bool{}
		for i := 0; i < len(d); i += AvgChunkSize {
			end := i + AvgChunkSize
			if end > len(d) {
				end = len(d)
			}
			m[sha256.Sum256(d[i:end])] = true
		}
		return m
	}
	h1 := fixed(v1)
	var fixedNew, fixedTotal int
	for i := 0; i < len(v2); i += AvgChunkSize {
		end := i + AvgChunkSize
		if end > len(v2) {
			end = len(v2)
		}
		fixedTotal += end - i
		if !h1[sha256.Sum256(v2[i:end])] {
			fixedNew += end - i
		}
	}

	idxBytes := headerSize + len(e2)*entryStride
	t.Logf("v2 size:                 %d bytes", cdcTotal)
	t.Logf("CAS (FastCDC) new bytes: %d (%.1f%% of layer)", cdcNew, 100*float64(cdcNew)/float64(cdcTotal))
	t.Logf("fixed-size   new bytes:  %d (%.1f%% of layer)", fixedNew, 100*float64(fixedNew)/float64(fixedTotal))
	t.Logf("CAS index overhead:      %d bytes (%.3f%% of layer)", idxBytes, 100*float64(idxBytes)/float64(cdcTotal))
	t.Logf("chunks v1/v2:            %d / %d", len(e1), len(e2))
	if cdcNew >= fixedNew {
		t.Fatalf("FastCDC (%d) did not beat fixed-size (%d) on a shifted layer", cdcNew, fixedNew)
	}
}
