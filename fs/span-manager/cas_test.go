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
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/awslabs/soci-snapshotter/cache"
	"github.com/awslabs/soci-snapshotter/cas"
	"github.com/awslabs/soci-snapshotter/util/testutil"
	"github.com/awslabs/soci-snapshotter/ztoc"
	"github.com/awslabs/soci-snapshotter/ztoc/compression"
	"github.com/opencontainers/go-digest"
)

// countingReaderAt counts registry-equivalent reads.
type countingReaderAt struct {
	inner *io.SectionReader
	calls atomic.Int64
	bytes atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	c.bytes.Add(int64(len(p)))
	return c.inner.ReadAt(p, off)
}

const casTestSpanSize = 64 * 1024

// casTestOpts makes chunks smaller than spans so plenty straddle boundaries.
func casTestOpts(layer, ztocDigest digest.Digest) cas.BuildOptions {
	o := cas.DefaultBuildOptions()
	o.Large = cas.ChunkerParams{Min: 4 * 1024, Target: 16 * 1024, Max: 48 * 1024}
	o.Small = cas.ChunkerParams{Min: 512, Target: 2 * 1024, Max: 8 * 1024}
	o.WholeFileMax = 24 * 1024
	o.SmallFileMax = 1024
	o.MetaExtentMax = casTestSpanSize
	o.LayerDigest = layer
	o.ZtocDigest = ztocDigest
	return o
}

type casLayer struct {
	toc      *ztoc.Ztoc
	tarData  []byte // compressed layer bytes
	reader   *countingReaderAt
	digest   digest.Digest
	index    *cas.Index // for test inspection; each open() maps its own copy
	indexP   string
	ckpts    []byte // New() drops toc.Checkpoints; keep a copy so the layer can be opened again
	files    map[string][]byte
	spanMgr  *SpanManager
	spanCach cache.BlobCache
}

// buildCASLayer builds a gzip layer, its zTOC and its chunk index.
func buildCASLayer(t *testing.T, entries []testutil.TarEntry, files map[string][]byte) *casLayer {
	t.Helper()
	tarReader := testutil.BuildTarGz(entries, gzip.BestSpeed)
	tarFileName, tarData, err := testutil.WriteTarToTempFile("cas-layer.*", tarReader)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tarFileName)
	toc, err := ztoc.NewBuilder("test").BuildZtoc(tarFileName, casTestSpanSize)
	if err != nil {
		t.Fatal(err)
	}
	layerDigest := digest.FromBytes(tarData)
	gz, err := gzip.NewReader(bytes.NewReader(tarData))
	if err != nil {
		t.Fatal(err)
	}
	m, err := cas.BuildFromTar(gz, casTestOpts(layerDigest, digest.FromString("ztoc")))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := cas.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "chunk.idx")
	if err := os.WriteFile(p, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ix, err := cas.OpenFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return &casLayer{
		toc:     toc,
		tarData: tarData,
		reader:  &countingReaderAt{inner: io.NewSectionReader(bytes.NewReader(tarData), 0, int64(len(tarData)))},
		digest:  layerDigest,
		index:   ix,
		indexP:  p,
		ckpts:   append([]byte{}, toc.Checkpoints...),
		files:   files,
	}
}

func (l *casLayer) open(t *testing.T, store *cas.Store, pub *cas.Publisher, key string) *SpanManager {
	t.Helper()
	l.spanCach = cache.NewMemoryCache()
	l.toc.Checkpoints = append([]byte{}, l.ckpts...)
	sr := io.NewSectionReader(l.reader, 0, int64(len(l.tarData)))
	m, err := New(l.toc, sr, l.spanCach, 0, l.digest)
	if err != nil {
		t.Fatal(err)
	}
	ix, err := cas.OpenFile(l.indexP)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.AttachCAS(ix, store, pub, key); err != nil {
		t.Fatal(err)
	}
	// New verifies the gzip header through the reader; that is not a span fetch.
	l.reader.calls.Store(0)
	l.spanMgr = m
	return m
}

// readAll reads every file's payload and, like fs/reader's verification on
// first open, its tar header.
func (l *casLayer) readAll(t *testing.T, m *SpanManager) {
	t.Helper()
	for name, want := range l.files {
		got, err := getFileContentFromSpans(m, l.toc, name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("content mismatch for %s", name)
		}
		var fm *ztoc.FileMetadata
		for i := range l.toc.FileMetadata {
			if l.toc.FileMetadata[i].Name == name {
				fm = &l.toc.FileMetadata[i]
			}
		}
		rc, err := m.GetContents(fm.TarHeaderOffset, fm.UncompressedOffset)
		if err != nil {
			t.Fatalf("read header of %s: %v", name, err)
		}
		hdr, err := io.ReadAll(rc)
		rc.Close()
		if err != nil || len(hdr) != int(fm.UncompressedOffset-fm.TarHeaderOffset) || !bytes.Contains(hdr, []byte(name)) {
			t.Fatalf("bad tar header for %s: %v", name, err)
		}
	}
}

func (l *casLayer) readFile(t *testing.T, m *SpanManager, name string) {
	t.Helper()
	got, err := getFileContentFromSpans(m, l.toc, name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if !bytes.Equal(got, l.files[name]) {
		t.Fatalf("content mismatch for %s", name)
	}
}

// waitChunked waits until every span that was ever fetched is in the chunked
// state. Spans never read (e.g. one holding only the tar trailer) stay
// unrequested.
func waitChunked(t *testing.T, m *SpanManager) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		all := true
		for _, s := range m.spans {
			if !s.checkState(chunked) && !s.checkState(unrequested) {
				all = false
				break
			}
		}
		if all {
			return
		}
		if time.Now().After(deadline) {
			var states []string
			for _, s := range m.spans {
				states = append(states, fmt.Sprint(s.state.Load()))
			}
			t.Fatalf("spans never all chunked: %v", states)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func testEntries(t *testing.T) ([]testutil.TarEntry, map[string][]byte) {
	tRand := testutil.NewTestRand(t)
	files := map[string][]byte{}
	var entries []testutil.TarEntry
	add := func(name string, data []byte) {
		files[name] = data
		entries = append(entries, testutil.File(name, string(data)))
	}
	// three spans' worth of one big file, CDC'd into ~16K chunks that straddle 64K spans
	add("big", tRand.RandomByteData(3*casTestSpanSize+7777))
	for i := 0; i < 30; i++ {
		add(fmt.Sprintf("tiny-%02d", i), tRand.RandomByteData(int64(200+i*17)))
	}
	add("mid", tRand.RandomByteData(20*1024))
	entries = append(entries, testutil.Dir("dir/"))
	add("dir/late", tRand.RandomByteData(90*1024))
	return entries, files
}

func TestCASColdThenWarmReads(t *testing.T) {
	entries, files := testEntries(t)
	layer := buildCASLayer(t, entries, files)
	store, err := cas.OpenStore(cas.StoreConfig{Root: t.TempDir(), MaxBytes: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pub := cas.NewPublisher(store, 2, 8<<20)
	defer pub.Close()

	m := layer.open(t, store, pub, "L1")
	layer.readAll(t, m)
	cold := layer.reader.calls.Load()
	if cold == 0 {
		t.Fatal("expected registry fetches on a cold read")
	}
	waitChunked(t, m)
	st := store.Stats()
	if st.Objects != int64(layer.index.NumChunks()) {
		t.Fatalf("expected every chunk published, got %d of %d", st.Objects, layer.index.NumChunks())
	}
	if st.PinnedBytes != st.TotalBytes || st.PinnedBytes == 0 {
		t.Fatalf("all content must be pinned by the mounted layer: %+v", st)
	}
	// per-layer copies are gone
	for i := range m.spans {
		if _, err := layer.spanCach.Get(fmt.Sprintf("%d", i)); err == nil {
			t.Fatalf("span %d still in the per-layer cache after release", i)
		}
	}
	// warm: no registry traffic
	layer.readAll(t, m)
	if got := layer.reader.calls.Load(); got != cold {
		t.Fatalf("warm reads hit the registry: %d -> %d", cold, got)
	}
	// prefetch/background paths are no-ops for chunked spans
	for i := range m.spans {
		if err := m.ResolveSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
		if err := m.FetchSingleSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
	}
	if got := layer.reader.calls.Load(); got != cold {
		t.Fatal("resolve/fetch of chunked spans must not touch the registry")
	}
	// unmount: with max_bytes=0 everything is deleted
	m.Close()
	if st := store.Stats(); st.TotalBytes != 0 || st.Objects != 0 {
		t.Fatalf("store not emptied after last unpin: %+v", st)
	}
}

func TestCASCrossLayerReuse(t *testing.T) {
	entries, files := testEntries(t)
	layerA := buildCASLayer(t, entries, files)
	// Rebuild: a new file first (shifts every offset), one tiny file changed, everything else identical.
	entriesB := append([]testutil.TarEntry{testutil.File("new-first", "hello, new build")}, entries...)
	filesB := map[string][]byte{"new-first": []byte("hello, new build")}
	for k, v := range files {
		filesB[k] = v
	}
	changed := append([]byte("changed:"), files["tiny-05"]...)
	filesB["tiny-05"] = changed
	// entriesB: new-first, big, tiny-00..tiny-29, ... so tiny-05 is at index 7
	entriesB[7] = testutil.File("tiny-05", string(changed))
	layerB := buildCASLayer(t, entriesB, filesB)

	store, err := cas.OpenStore(cas.StoreConfig{Root: t.TempDir(), MaxBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pub := cas.NewPublisher(store, 2, 8<<20)
	defer pub.Close()

	mA := layerA.open(t, store, pub, "A")
	layerA.readAll(t, mA)
	waitChunked(t, mA)
	mA.Close()
	if st := store.Stats(); st.PinnedBytes != 0 || st.TotalBytes == 0 {
		t.Fatalf("content must be retained after unmount with a cap: %+v", st)
	}

	mB := layerB.open(t, store, pub, "B")
	// The large and mid files are byte-identical: served entirely from the store.
	layerB.readFile(t, mB, "big")
	layerB.readFile(t, mB, "mid")
	layerB.readFile(t, mB, "dir/late")
	if got := layerB.reader.calls.Load(); got != 0 {
		t.Fatalf("identical files in a rebuilt layer must not hit the registry, got %d fetches", got)
	}
	// The changed tiny file is a miss; it lives in a packed chunk with neighbours.
	layerB.readFile(t, mB, "tiny-05")
	if got := layerB.reader.calls.Load(); got == 0 {
		t.Fatal("changed file must be fetched")
	}
	layerB.readAll(t, mB)
	waitChunked(t, mB)
	mB.Close()
}

func TestCASBackgroundFetchSkipsResidentSpans(t *testing.T) {
	entries, files := testEntries(t)
	layer := buildCASLayer(t, entries, files)
	store, err := cas.OpenStore(cas.StoreConfig{Root: t.TempDir(), MaxBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pub := cas.NewPublisher(store, 2, 8<<20)
	defer pub.Close()

	m := layer.open(t, store, pub, "L")
	layer.readAll(t, m)
	waitChunked(t, m)
	m.Close()

	// same layer again (e.g. daemon restart): every span skips the registry
	layer.reader.calls.Store(0)
	m2 := layer.open(t, store, pub, "L")
	for i := range m2.spans {
		if err := m2.FetchSingleSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
		if !m2.spans[i].checkState(chunked) {
			t.Fatalf("span %d should be chunked without fetching", i)
		}
	}
	if layer.reader.calls.Load() != 0 {
		t.Fatal("background fetch touched the registry although all chunks were resident")
	}
	layer.readAll(t, m2)
	if layer.reader.calls.Load() != 0 {
		t.Fatal("reads touched the registry although all chunks were resident")
	}
	m2.Close()
}

func TestCASMissingChunkRecovers(t *testing.T) {
	entries, files := testEntries(t)
	layer := buildCASLayer(t, entries, files)
	store, err := cas.OpenStore(cas.StoreConfig{Root: t.TempDir(), MaxBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pub := cas.NewPublisher(store, 2, 8<<20)
	defer pub.Close()

	m := layer.open(t, store, pub, "L")
	layer.readAll(t, m)
	waitChunked(t, m)
	cold := layer.reader.calls.Load()

	// Delete the chunk holding the start of "mid" behind the store's back.
	md, _ := layer.toc.GetMetadataEntry("mid")
	segs, _ := layer.index.Lookup(uint64(md.UncompressedOffset), uint64(md.UncompressedOffset)+1, nil)
	victim := layer.index.Chunk(uint64(segs[0].Chunk)).Digest
	if err := os.Remove(store.Path(victim)); err != nil {
		t.Fatal(err)
	}
	layer.readFile(t, m, "mid")
	if layer.reader.calls.Load() == cold {
		t.Fatal("a missing chunk must trigger a refetch of its span")
	}
	// and the chunk comes back
	waitChunked(t, m)
	if !store.Has(victim) {
		t.Fatal("chunk not republished after recovery")
	}
	m.Close()
}

func TestCASAttachRejectsWrongLayer(t *testing.T) {
	entries, files := testEntries(t)
	layer := buildCASLayer(t, entries, files)
	store, err := cas.OpenStore(cas.StoreConfig{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pub := cas.NewPublisher(store, 1, 1<<20)
	defer pub.Close()
	sr := io.NewSectionReader(layer.reader, 0, int64(len(layer.tarData)))
	m, err := New(layer.toc, sr, cache.NewMemoryCache(), 0, digest.FromString("some-other-layer"))
	if err != nil {
		t.Fatal(err)
	}
	ix, err := cas.OpenFile(layer.indexP)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	if err := m.AttachCAS(ix, store, pub, "L"); !errors.Is(err, cas.ErrIndexMismatch) {
		t.Fatalf("expected index mismatch, got %v", err)
	}
	m.Close()
}
