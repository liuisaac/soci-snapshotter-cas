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
	"compress/gzip"
	"io"
	"testing"

	"github.com/awslabs/soci-snapshotter/cache"
	"github.com/awslabs/soci-snapshotter/cas"
	"github.com/awslabs/soci-snapshotter/util/testutil"
	"github.com/awslabs/soci-snapshotter/ztoc"
	"github.com/awslabs/soci-snapshotter/ztoc/compression"
	"github.com/opencontainers/go-digest"
)

func readAll(b *testing.B, m *SpanManager, total compression.Offset) {
	rc, err := m.GetContents(0, total)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, rc); err != nil {
		b.Fatal(err)
	}
	rc.Close()
}

// BenchmarkReadPaths compares warm read throughput across the stock span-cache
// hit path and the CAS content-store hit path, plus the CAS cold (miss) path.
func BenchmarkReadPaths(b *testing.B) {
	const spanSize compression.Offset = 65536
	r := testutil.NewTestRand(b)
	content := string(r.RandomByteData(16 * 1024 * 1024))
	entries := []testutil.TarEntry{testutil.File("f", content)}

	buildStock := func() (*SpanManager, compression.Offset) {
		toc, rd, err := ztoc.BuildZtocReader(nil, entries, gzip.BestCompression, int64(spanSize))
		if err != nil {
			b.Fatal(err)
		}
		m, err := New(toc, rd, cache.NewMemoryCache(), 0, digest.FromString("stock"))
		if err != nil {
			b.Fatal(err)
		}
		return m, toc.UncompressedArchiveSize
	}

	buildCAS := func(store *cas.Store, name string) (*SpanManager, compression.Offset) {
		m, toc, _ := buildCASLayer(b, store, name, content, spanSize)
		return m, toc.UncompressedArchiveSize
	}

	// Stock warm: span cache holds uncompressed spans after the first read.
	b.Run("stock-warm-spancache-hit", func(b *testing.B) {
		m, total := buildStock()
		defer m.Close()
		readAll(b, m, total) // warm
		b.SetBytes(int64(total))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			readAll(b, m, total)
		}
	})

	// CAS warm: content store holds every chunk after the first read.
	b.Run("cas-warm-store-hit", func(b *testing.B) {
		store, err := cas.NewStore(cas.StoreConfig{Root: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		defer store.Close()
		m, total := buildCAS(store, "warm")
		defer m.Close()
		readAll(b, m, total) // warm (populate store)
		b.SetBytes(int64(total))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			readAll(b, m, total)
		}
	})

	// CAS cross-layer warm: layer B reads content layer A already published.
	b.Run("cas-crosslayer-store-hit", func(b *testing.B) {
		store, err := cas.NewStore(cas.StoreConfig{Root: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		defer store.Close()
		ma, totalA := buildCAS(store, "layer-a")
		defer ma.Close()
		readAll(b, ma, totalA) // A populates the shared store
		b.SetBytes(int64(totalA))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			// fresh B each iter so every span starts unrequested -> pure hits
			b.StopTimer()
			mb, totalB := buildCAS(store, "layer-b")
			b.StartTimer()
			readAll(b, mb, totalB)
			b.StopTimer()
			mb.Close()
			b.StartTimer()
		}
	})

	// CAS cold: fresh store + manager each iter (miss => inflate + hash + publish).
	b.Run("cas-cold-miss", func(b *testing.B) {
		b.SetBytes(int64(16 * 1024 * 1024))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			store, err := cas.NewStore(cas.StoreConfig{Root: b.TempDir()})
			if err != nil {
				b.Fatal(err)
			}
			m, total := buildCAS(store, "cold")
			b.StartTimer()
			readAll(b, m, total)
			b.StopTimer()
			m.Close()
			store.Close()
			b.StartTimer()
		}
	})
}
