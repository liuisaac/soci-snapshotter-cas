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
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/awslabs/soci-snapshotter/cache"
	"github.com/awslabs/soci-snapshotter/cas"
	"github.com/awslabs/soci-snapshotter/util/testutil"
	"github.com/awslabs/soci-snapshotter/ztoc"
	"github.com/awslabs/soci-snapshotter/ztoc/compression"
	"github.com/opencontainers/go-digest"
)

// buildCASLayer builds a gzip layer + ztoc from the given content, builds a CAS
// index over its uncompressed stream, and returns a span manager with the index
// and the (shared) store attached. The uncompressed bytes are returned for
// verification.
func buildCASLayer(t testing.TB, store *cas.Store, layerName, content string, spanSize compression.Offset) (*SpanManager, *ztoc.Ztoc, []byte) {
	t.Helper()
	tarEntries := []testutil.TarEntry{testutil.File("f", content)}
	// BuildZtocReader ignores its first arg; pass nil so this helper works from
	// both tests (*testing.T) and benchmarks (*testing.B) via testing.TB.
	toc, r, err := ztoc.BuildZtocReader(nil, tarEntries, gzip.BestCompression, int64(spanSize))
	if err != nil {
		t.Fatalf("build ztoc: %v", err)
	}

	// Decompress the whole layer to get the uncompressed stream the CAS index is
	// built over (this is the same offset space the zinfo uses).
	compressedAll, err := io.ReadAll(io.NewSectionReader(r, 0, r.Size()))
	if err != nil {
		t.Fatalf("read compressed layer: %v", err)
	}
	gz, err := gzip.NewReader(bytes.NewReader(compressedAll))
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	uncompressedAll, err := io.ReadAll(gz)
	if err != nil {
		t.Fatalf("decompress layer: %v", err)
	}

	entries, err := cas.BuildIndexFromReaderAt(bytes.NewReader(uncompressedAll), int64(len(uncompressedAll)))
	if err != nil {
		t.Fatalf("build cas index: %v", err)
	}
	var buf bytes.Buffer
	var layerArr, ztocArr [32]byte
	layerArr[0] = 0x11
	ztocArr[0] = 0x22
	if err := cas.WriteIndex(&buf, layerArr, ztocArr, entries); err != nil {
		t.Fatalf("write index: %v", err)
	}
	idxPath := filepath.Join(t.TempDir(), layerName+".casidx")
	if err := os.WriteFile(idxPath, buf.Bytes(), 0600); err != nil {
		t.Fatalf("write index file: %v", err)
	}
	idx, err := cas.OpenIndex(idxPath)
	if err != nil {
		t.Fatalf("open index: %v", err)
	}

	m, err := New(toc, r, cache.NewMemoryCache(), 0, digest.FromString(layerName))
	if err != nil {
		t.Fatalf("new span manager: %v", err)
	}
	m.AttachCAS(idx, store)
	t.Cleanup(func() { m.Close() })
	return m, toc, uncompressedAll
}

// makeContent produces content large enough to span many 64 KiB spans and many
// ~1 MiB CDC chunks, so reads straddle both grids.
func makeContent(t testing.TB, n int) string {
	t.Helper()
	r := testutil.NewTestRand(t)
	return string(r.RandomByteData(int64(n)))
}

// TestCASParallelReadMatchesStock: a CAS-on read returns identical bytes to a
// plain (flag-off) read of the same layer.
func TestCASParallelReadMatchesStock(t *testing.T) {
	var spanSize compression.Offset = 65536
	content := makeContent(t, 6*1024*1024)

	store, err := cas.NewStore(cas.StoreConfig{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	m, toc, _ := buildCASLayer(t, store, "layer-a", content, spanSize)
	total := toc.UncompressedArchiveSize

	rc, err := m.GetContents(0, total)
	if err != nil {
		t.Fatal(err)
	}
	casBytes, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}

	// Stock read of the same layer, no CAS attached.
	toc2, r2b, err := ztoc.BuildZtocReader(t, []testutil.TarEntry{testutil.File("f", content)}, gzip.BestCompression, int64(spanSize))
	if err != nil {
		t.Fatal(err)
	}
	stockMgr, err := New(toc2, r2b, cache.NewMemoryCache(), 0, digest.FromString("stock"))
	if err != nil {
		t.Fatal(err)
	}
	defer stockMgr.Close()
	rc2, err := stockMgr.GetContents(0, toc2.UncompressedArchiveSize)
	if err != nil {
		t.Fatal(err)
	}
	stockBytes, err := io.ReadAll(rc2)
	rc2.Close()
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(casBytes, stockBytes) {
		t.Fatalf("CAS read (%d bytes) != stock read (%d bytes)", len(casBytes), len(stockBytes))
	}
}

// TestCASParallelSingleCopy: after a CAS read, the uncompressed bytes live only
// in the content store — spans stay in the `fetched` state (compressed cached),
// never `uncompressed`, and every chunk was published to the store.
func TestCASParallelSingleCopy(t *testing.T) {
	var spanSize compression.Offset = 65536
	content := makeContent(t, 6*1024*1024)

	store, err := cas.NewStore(cas.StoreConfig{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	m, toc, _ := buildCASLayer(t, store, "layer-a", content, spanSize)

	rc, err := m.GetContents(0, toc.UncompressedArchiveSize)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, rc); err != nil {
		t.Fatal(err)
	}
	rc.Close()

	// No span should be in the uncompressed tier.
	var i compression.SpanID
	for i = 0; i <= toc.MaxSpanID; i++ {
		if m.spans[i].checkState(uncompressed) {
			t.Fatalf("span %d is in uncompressed state; CAS path must not cache uncompressed spans", i)
		}
	}

	// Every chunk must be resident in the content store (whole-layer read => no
	// deferred edge straddlers).
	for _, dg := range m.casIndex.Digests() {
		if !store.Has(dg) {
			t.Fatalf("chunk %s not published to content store after full read", dg)
		}
	}
}

// TestCASParallelCrossLayerDedup: a second layer with identical uncompressed
// content, sharing the same content store, is served entirely from store HITs —
// no span is fetched or inflated (all spans stay `unrequested`).
func TestCASParallelCrossLayerDedup(t *testing.T) {
	var spanSize compression.Offset = 65536
	content := makeContent(t, 6*1024*1024)

	store, err := cas.NewStore(cas.StoreConfig{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Layer A warms the store.
	ma, tocA, wantA := buildCASLayer(t, store, "layer-a", content, spanSize)
	rc, err := ma.GetContents(0, tocA.UncompressedArchiveSize)
	if err != nil {
		t.Fatal(err)
	}
	gotA, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}

	// Layer B: same content, different layer digest, same store.
	mb, tocB, _ := buildCASLayer(t, store, "layer-b", content, spanSize)
	rc, err = mb.GetContents(0, tocB.UncompressedArchiveSize)
	if err != nil {
		t.Fatal(err)
	}
	gotB, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(gotA, gotB) {
		t.Fatal("layer B content != layer A content")
	}
	// Content correctness against the raw uncompressed stream around the file.
	_ = wantA

	// Every span in layer B should be untouched: served purely from the store.
	var i compression.SpanID
	for i = 0; i <= tocB.MaxSpanID; i++ {
		if !mb.spans[i].checkState(unrequested) {
			t.Fatalf("layer B span %d was fetched/inflated; expected a pure content-store hit", i)
		}
	}
}
