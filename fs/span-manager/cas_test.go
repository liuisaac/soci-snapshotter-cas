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
	"math/rand"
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

func (c *countingReaderAt) reset() { c.calls.Store(0); c.bytes.Store(0) }

const casTestSpanSize = 64 * 1024

// compressible returns pseudo-random but compressible bytes, so deflate
// emits many small blocks (as real layers do) rather than 64 KiB stored
// blocks.
func compressible(seed int64, n int) []byte {
	r := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Intn(20)) + 'a'
	}
	return b
}

// casTestOpts makes chunks smaller than spans so plenty straddle boundaries.
func casTestOpts(layer, ztocDigest digest.Digest, blocks []cas.Block, compSize uint64) cas.BuildOptions {
	o := cas.DefaultBuildOptions()
	o.Large = cas.ChunkerParams{Min: 4 * 1024, Target: 16 * 1024, Max: 48 * 1024}
	o.Small = cas.ChunkerParams{Min: 512, Target: 2 * 1024, Max: 8 * 1024}
	o.WholeFileMax = 24 * 1024
	o.SmallFileMax = 1024
	o.LayerDigest = layer
	o.ZtocDigest = ztocDigest
	o.Blocks = blocks
	o.CompressedSize = compSize
	return o
}

type casLayer struct {
	toc      *ztoc.Ztoc
	tarData  []byte // compressed layer bytes
	reader   *countingReaderAt
	digest   digest.Digest
	indexP   string
	ckpts    []byte // New() drops toc.Checkpoints; keep a copy so the layer can be opened again
	files    map[string][]byte
	spanMgr  *SpanManager
	spanCach cache.BlobCache
	nChunks  uint64
}

// buildCASLayer builds a gzip layer, its zTOC and its chunk index (through
// the artifact form, as the build side does).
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
	bbs, err := compression.GzipBlockBoundaries(tarFileName)
	if err != nil {
		t.Fatal(err)
	}
	blocks := make([]cas.Block, len(bbs))
	for i, b := range bbs {
		blocks[i] = cas.Block{In: uint64(b.In), Out: uint64(b.Out), Bits: b.Bits}
	}
	layerDigest := digest.FromBytes(tarData)
	gz, err := gzip.NewReader(bytes.NewReader(tarData))
	if err != nil {
		t.Fatal(err)
	}
	m, err := cas.BuildFromTar(gz, casTestOpts(layerDigest, digest.FromString("ztoc"), blocks, uint64(len(tarData))))
	if err != nil {
		t.Fatal(err)
	}
	art, err := cas.Marshal(m, true)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := cas.Expand(art)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "chunk.idx")
	if err := os.WriteFile(p, rt, 0600); err != nil {
		t.Fatal(err)
	}
	return &casLayer{
		toc:     toc,
		tarData: tarData,
		reader:  &countingReaderAt{inner: io.NewSectionReader(bytes.NewReader(tarData), 0, int64(len(tarData)))},
		digest:  layerDigest,
		indexP:  p,
		ckpts:   append([]byte{}, toc.Checkpoints...),
		files:   files,
		nChunks: uint64(len(m.Chunks)),
	}
}

func (l *casLayer) open(t *testing.T, store *cas.Store, pub *cas.Publisher) *SpanManager {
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
	if err := m.AttachCAS(ix, store, pub, l.digest.String()); err != nil {
		t.Fatal(err)
	}
	// New verifies the gzip header through the reader; that is not a span fetch.
	l.reader.reset()
	l.spanMgr = m
	return m
}

func (l *casLayer) fileMeta(t *testing.T, name string) *ztoc.FileMetadata {
	t.Helper()
	for i := range l.toc.FileMetadata {
		if l.toc.FileMetadata[i].Name == name {
			return &l.toc.FileMetadata[i]
		}
	}
	t.Fatalf("no such file %s", name)
	return nil
}

// readFile reads a file's payload and, like fs/reader's verification on
// first open, its tar header.
func (l *casLayer) readFile(t *testing.T, m *SpanManager, name string) {
	t.Helper()
	got, err := getFileContentFromSpans(m, l.toc, name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if !bytes.Equal(got, l.files[name]) {
		t.Fatalf("content mismatch for %s", name)
	}
	fm := l.fileMeta(t, name)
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

func (l *casLayer) readAll(t *testing.T, m *SpanManager) {
	t.Helper()
	for name := range l.files {
		l.readFile(t, m, name)
	}
}

// waitPublished waits until the store holds n objects of this layer.
func waitPublished(t *testing.T, store *cas.Store, want int64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		if store.Stats().Objects >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d chunks published", store.Stats().Objects, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func testEntries(t *testing.T, mtime time.Time) ([]testutil.TarEntry, map[string][]byte) {
	files := map[string][]byte{}
	var entries []testutil.TarEntry
	add := func(name string, data []byte) {
		files[name] = data
		entries = append(entries, testutil.File(name, string(data), testutil.WithFileModTime(mtime)))
	}
	add("big", compressible(1, 3*casTestSpanSize+7777))
	for i := 0; i < 30; i++ {
		add(fmt.Sprintf("tiny-%02d", i), compressible(int64(100+i), 200+i*17))
	}
	add("mid", compressible(2, 20*1024))
	entries = append(entries, testutil.Dir("dir/", testutil.WithDirModTime(mtime)))
	add("dir/late", compressible(3, 90*1024))
	return entries, files
}

func newStore(t *testing.T, retention cas.Retention) (*cas.Store, *cas.Publisher) {
	t.Helper()
	cfg := cas.StoreConfig{Root: t.TempDir(), Retention: retention}
	if retention == cas.RetentionSnapshot {
		cfg.MaxBytes = 64 << 20
	}
	store, err := cas.OpenStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	pub := cas.NewPublisher(store, 2, 8<<20)
	t.Cleanup(func() { pub.Close(); store.Close() })
	return store, pub
}

func TestCASColdThenWarmReads(t *testing.T) {
	entries, files := testEntries(t, time.Unix(1_600_000_000, 0))
	layer := buildCASLayer(t, entries, files)
	store, pub := newStore(t, cas.RetentionMount)

	m := layer.open(t, store, pub)
	layer.readAll(t, m)
	cold := layer.reader.bytes.Load()
	if cold == 0 {
		t.Fatal("expected registry fetches on a cold read")
	}
	waitPublished(t, store, int64(layer.nChunks))
	st := store.Stats()
	if st.PinnedBytes != st.TotalBytes || st.PinnedBytes == 0 {
		t.Fatalf("all content must be pinned by the mounted layer: %+v", st)
	}
	// the per-layer span cache is never written on the chunk path
	for i := range m.spans {
		if _, err := layer.spanCach.Get(fmt.Sprintf("%d", i)); err == nil {
			t.Fatalf("span %d was written to the per-layer cache", i)
		}
	}
	// warm: no registry traffic, headers included
	layer.reader.reset()
	layer.readAll(t, m)
	if got := layer.reader.bytes.Load(); got != 0 {
		t.Fatalf("warm reads hit the registry: %d bytes", got)
	}
	// prefetch/background paths: all chunks resident -> chunked, no registry
	for i := range m.spans {
		if err := m.FetchSingleSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
		if err := m.ResolveSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
		if !m.spans[i].checkState(chunked) {
			t.Fatalf("span %d not chunked", i)
		}
	}
	if got := layer.reader.bytes.Load(); got != 0 {
		t.Fatal("resolve/fetch of resident spans must not touch the registry")
	}
	// unmount: with mount retention everything is deleted
	m.Close()
	if st := store.Stats(); st.TotalBytes != 0 || st.Objects != 0 {
		t.Fatalf("store not emptied after last unpin: %+v", st)
	}
}

func TestCASBackgroundFetchPublishesAndSkips(t *testing.T) {
	entries, files := testEntries(t, time.Unix(1_600_000_000, 0))
	layer := buildCASLayer(t, entries, files)
	store, pub := newStore(t, cas.RetentionSnapshot)

	// cold: the background fetcher alone populates the store
	m := layer.open(t, store, pub)
	for i := range m.spans {
		if err := m.FetchSingleSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
		if !m.spans[i].checkState(chunked) {
			t.Fatalf("span %d not chunked after background fetch", i)
		}
	}
	bg := layer.reader.bytes.Load()
	if bg == 0 || bg > int64(len(layer.tarData))+1024 {
		t.Fatalf("background fetch should read about the whole layer once, read %d of %d", bg, len(layer.tarData))
	}
	waitPublished(t, store, int64(layer.nChunks))
	// reads after a full background fetch: zero registry
	layer.reader.reset()
	layer.readAll(t, m)
	if layer.reader.bytes.Load() != 0 {
		t.Fatal("reads after background fetch touched the registry")
	}
	m.Close()
	if st := store.Stats(); st.PinnedBytes != 0 || st.RetainedBytes == 0 {
		t.Fatalf("content must be retained after unmount with snapshot retention: %+v", st)
	}

	// same layer again (e.g. daemon restart): every span skips the registry
	m2 := layer.open(t, store, pub)
	for i := range m2.spans {
		if err := m2.FetchSingleSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
		if !m2.spans[i].checkState(chunked) {
			t.Fatalf("span %d should be chunked without fetching", i)
		}
	}
	if layer.reader.bytes.Load() != 0 {
		t.Fatal("background fetch touched the registry although all chunks were resident")
	}
	layer.readAll(t, m2)
	if layer.reader.bytes.Load() != 0 {
		t.Fatal("reads touched the registry although all chunks were resident")
	}
	m2.Close()
	// containerd removes the snapshot: everything goes
	if err := store.Forget(layer.digest.String()); err != nil {
		t.Fatal(err)
	}
	if st := store.Stats(); st.TotalBytes != 0 {
		t.Fatalf("forget must delete the layer's chunks: %+v", st)
	}
}

// TestCASRebuiltLayer is the scenario the feature exists for: the same
// content rebuilt with every mtime changed (so every tar header differs), a
// new file first (so every offset shifts) and one small file changed.
func TestCASRebuiltLayer(t *testing.T) {
	entries, files := testEntries(t, time.Unix(1_600_000_000, 0))
	layerA := buildCASLayer(t, entries, files)

	entriesB, filesB := testEntries(t, time.Unix(1_700_000_000, 0))
	changed := append([]byte("changed:"), files["tiny-05"]...)
	filesB["tiny-05"] = changed
	entriesB[6] = testutil.File("tiny-05", string(changed), testutil.WithFileModTime(time.Unix(1_700_000_000, 0)))
	entriesB = append([]testutil.TarEntry{testutil.File("new-first", "hello, new build")}, entriesB...)
	filesB["new-first"] = []byte("hello, new build")
	layerB := buildCASLayer(t, entriesB, filesB)

	store, pub := newStore(t, cas.RetentionSnapshot)

	// run A, background-fetch everything, unmount
	mA := layerA.open(t, store, pub)
	for i := range mA.spans {
		if err := mA.FetchSingleSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
	}
	waitPublished(t, store, int64(layerA.nChunks))
	mA.Close()

	// start B: unchanged files, headers included, need no network at all
	mB := layerB.open(t, store, pub)
	for _, name := range []string{"big", "mid", "dir/late", "tiny-20", "tiny-29"} {
		layerB.readFile(t, mB, name)
	}
	if got := layerB.reader.bytes.Load(); got != 0 {
		t.Fatalf("unchanged files of a rebuilt layer must not hit the registry, got %d bytes", got)
	}
	// the changed tiny file costs a block, not a span
	layerB.readFile(t, mB, "tiny-05")
	fetched := layerB.reader.bytes.Load()
	if fetched == 0 {
		t.Fatal("changed file must be fetched")
	}
	if fetched >= casTestSpanSize {
		t.Fatalf("a changed small file cost %d compressed bytes, at least a whole span", fetched)
	}
	// and the whole rebuilt layer, background-fetched, costs far less than
	// the layer: only the blocks holding changed bytes
	layerB.reader.reset()
	for i := range mB.spans {
		if err := mB.FetchSingleSpan(compression.SpanID(i)); err != nil {
			t.Fatal(err)
		}
	}
	bg := layerB.reader.bytes.Load()
	if bg*4 > int64(len(layerB.tarData)) {
		t.Fatalf("background fetch of a rebuilt layer read %d of %d compressed bytes; expected under a quarter", bg, len(layerB.tarData))
	}
	layerB.readAll(t, mB)
	mB.Close()
}

func TestCASWindowFallbackAndMissingChunk(t *testing.T) {
	entries, files := testEntries(t, time.Unix(1_600_000_000, 0))
	layer := buildCASLayer(t, entries, files)
	store, pub := newStore(t, cas.RetentionSnapshot)
	m := layer.open(t, store, pub)

	// Read the tail of "big" on a cold store: the 32 KiB window preceding the
	// needed blocks lives in chunks that are neither resident nor requested,
	// so the checkpoint path must be taken and still produce correct bytes.
	fm := layer.fileMeta(t, "big")
	tail := fm.UncompressedOffset + fm.UncompressedSize - 5000
	rc, err := m.GetContents(tail, tail+4000)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	want := files["big"][len(files["big"])-5000 : len(files["big"])-1000]
	if !bytes.Equal(got, want) {
		t.Fatal("tail read through the window fallback returned wrong bytes")
	}
	// the rest of the file, then everything
	layer.readAll(t, m)
	waitPublished(t, store, int64(layer.nChunks))

	// Drop a chunk (as the store does on a read failure): the next read
	// refetches it, block-granular, and republishes it.
	mid := layer.fileMeta(t, "mid")
	segs, _ := func() ([]cas.Segment, bool) {
		ix, _ := cas.OpenFile(layer.indexP)
		defer ix.Close()
		return ix.Lookup(uint64(mid.UncompressedOffset), uint64(mid.UncompressedOffset)+1, nil)
	}()
	ix, _ := cas.OpenFile(layer.indexP)
	victim := ix.Chunk(uint64(segs[0].Chunk)).Digest
	ix.Close()
	if err := store.Delete(victim); err != nil {
		t.Fatal(err)
	}
	layer.reader.reset()
	layer.readFile(t, m, "mid")
	if layer.reader.bytes.Load() == 0 {
		t.Fatal("a missing chunk must trigger a refetch")
	}
	if layer.reader.bytes.Load() >= casTestSpanSize {
		t.Fatalf("refetch of one chunk cost %d bytes, a whole span", layer.reader.bytes.Load())
	}
	deadline := time.Now().Add(10 * time.Second)
	for !store.Has(victim) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !store.Has(victim) {
		t.Fatal("chunk not republished after recovery")
	}
	m.Close()
}

func TestCASConcurrentReadsFetchOnce(t *testing.T) {
	entries, files := testEntries(t, time.Unix(1_600_000_000, 0))
	layer := buildCASLayer(t, entries, files)
	store, pub := newStore(t, cas.RetentionMount)
	m := layer.open(t, store, pub)
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		go func() {
			got, err := getFileContentFromSpans(m, layer.toc, "big")
			if err == nil && !bytes.Equal(got, files["big"]) {
				err = errors.New("content mismatch")
			}
			errs <- err
		}()
	}
	for i := 0; i < 16; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	// 16 concurrent readers of the same cold file must not multiply traffic
	if b := layer.reader.bytes.Load(); b > 3*int64(len(layer.tarData)) {
		t.Fatalf("concurrent cold reads fetched %d bytes for a %d-byte layer", b, len(layer.tarData))
	}
	m.Close()
}

func TestCASAttachRejectsWrongLayer(t *testing.T) {
	entries, files := testEntries(t, time.Unix(1_600_000_000, 0))
	layer := buildCASLayer(t, entries, files)
	store, pub := newStore(t, cas.RetentionMount)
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
