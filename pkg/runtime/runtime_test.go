package runtime_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/internal/testutil"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
	scasruntime "github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/runtime"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/store"
)

type fakeIndex []index.Entry

func (f fakeIndex) Lookup(start, end uint64) []index.Entry {
	var out []index.Entry
	for _, e := range f {
		if e.End() > start && e.AbsoluteOffset < end {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AbsoluteOffset < out[j].AbsoluteOffset })
	return out
}

func TestPlanIncludesSparseGaps(t *testing.T) {
	idx := fakeIndex{
		{AbsoluteOffset: 100, Length: 50},
		{AbsoluteOffset: 200, Length: 25},
	}
	segments, err := scasruntime.Plan(idx, 75, 175)
	if err != nil {
		t.Fatal(err)
	}
	wantKinds := []scasruntime.SegmentKind{
		scasruntime.SegmentBacking, scasruntime.SegmentCAS,
		scasruntime.SegmentBacking, scasruntime.SegmentCAS,
		scasruntime.SegmentBacking,
	}
	if len(segments) != len(wantKinds) {
		t.Fatalf("got %d segments: %+v", len(segments), segments)
	}
	for i, kind := range wantKinds {
		if segments[i].Kind != kind {
			t.Fatalf("segment %d kind %d, want %d", i, segments[i].Kind, kind)
		}
	}
}

func TestPartialMissDoesNotCompleteChunk(t *testing.T) {
	data := testutil.RandomBytes(4096, 1)
	entryBytes := data[1000:2000]
	entry := index.Entry{AbsoluteOffset: 1000, Length: 1000, Digest: digest.Sum(entryBytes)}
	backing := &testutil.CountingReaderAt{Data: data}
	cache, err := store.Open(store.Config{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	overlay, err := scasruntime.New(scasruntime.Config{
		Index: fakeIndex{entry}, Store: cache, Namespace: "tenant", Backing: backing, PopulateFullReads: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 100)
	if _, err := overlay.ReadAt(got, 1200); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data[1200:1300]) {
		t.Fatal("wrong fallback bytes")
	}
	if cache.Has("tenant", entry.Digest) {
		t.Fatal("partial read caused completion fetch/publication")
	}
	if backing.Bytes != 100 {
		t.Fatalf("backing read %d bytes, want exactly 100", backing.Bytes)
	}
}

func TestObserveAvailableMakesFutureReadWarm(t *testing.T) {
	data := testutil.RandomBytes(8192, 2)
	entryBytes := data[2048:4096]
	entry := index.Entry{AbsoluteOffset: 2048, Length: uint32(len(entryBytes)), Digest: digest.Sum(entryBytes)}
	backing := &testutil.CountingReaderAt{Data: data}
	cache, err := store.Open(store.Config{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	overlay, _ := scasruntime.New(scasruntime.Config{Index: fakeIndex{entry}, Store: cache, Namespace: "tenant", Backing: backing})

	if n, err := overlay.ObserveAvailable(context.Background(), 2100, data[2100:3000]); err != nil || n != 0 {
		t.Fatalf("partial observation published %d, err %v", n, err)
	}
	if n, err := overlay.ObserveAvailable(context.Background(), 1024, data[1024:5120]); err != nil || n != 1 {
		t.Fatalf("full observation published %d, err %v", n, err)
	}
	got := make([]byte, 512)
	if _, err := overlay.ReadAt(got, 2500); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data[2500:3012]) || backing.Bytes != 0 {
		t.Fatalf("warm read used backing=%d or returned wrong bytes", backing.Bytes)
	}
}

func TestFullColdReadMayPopulateWithoutAmplification(t *testing.T) {
	data := testutil.RandomBytes(4096, 3)
	entryBytes := data[1000:2000]
	entry := index.Entry{AbsoluteOffset: 1000, Length: 1000, Digest: digest.Sum(entryBytes)}
	backing := &testutil.CountingReaderAt{Data: data}
	cache, _ := store.Open(store.Config{Root: t.TempDir()})
	overlay, _ := scasruntime.New(scasruntime.Config{Index: fakeIndex{entry}, Store: cache, Namespace: "tenant", Backing: backing, PopulateFullReads: true})
	got := make([]byte, 1000)
	if _, err := overlay.ReadAt(got, 1000); err != nil {
		t.Fatal(err)
	}
	if !cache.Has("tenant", entry.Digest) || backing.Bytes != 1000 {
		t.Fatalf("expected exact full backing read and publication, bytes=%d resident=%v", backing.Bytes, cache.Has("tenant", entry.Digest))
	}
	backing.Bytes = 0
	if _, err := overlay.ReadAt(got, 1000); err != nil {
		t.Fatal(err)
	}
	if backing.Bytes != 0 {
		t.Fatal("second read was not warm")
	}
}

func TestCorruptObjectFallsBack(t *testing.T) {
	root := t.TempDir()
	data := testutil.RandomBytes(4096, 4)
	entryBytes := data[512:1536]
	entry := index.Entry{AbsoluteOffset: 512, Length: uint32(len(entryBytes)), Digest: digest.Sum(entryBytes)}
	cache, _ := store.Open(store.Config{Root: root})
	if err := cache.Put(context.Background(), "tenant", entry.Digest, bytes.NewReader(entryBytes), int64(len(entryBytes))); err != nil {
		t.Fatal(err)
	}
	var objectPath string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == entry.Digest.String() {
			objectPath = path
		}
		return nil
	})
	if err := os.WriteFile(objectPath, bytes.Repeat([]byte{0xff}, len(entryBytes)), 0o600); err != nil {
		t.Fatal(err)
	}
	cache, err := store.Open(store.Config{Root: root, VerifyOnOpen: true})
	if err != nil {
		t.Fatal(err)
	}
	backing := &testutil.CountingReaderAt{Data: data}
	overlay, _ := scasruntime.New(scasruntime.Config{Index: fakeIndex{entry}, Store: cache, Namespace: "tenant", Backing: backing})
	got := make([]byte, 100)
	if _, err := overlay.ReadAt(got, 600); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data[600:700]) || backing.Bytes != 100 {
		t.Fatal("corrupt cache did not safely fall back")
	}
	if overlay.Snapshot().CorruptFallbacks != 1 {
		t.Fatalf("missing corrupt-fallback metric: %+v", overlay.Snapshot())
	}
}

func TestColdAdjacentMissesAreCoalesced(t *testing.T) {
	data := testutil.RandomBytes(16*1024, 44)
	entries := fakeIndex{
		{AbsoluteOffset: 1024, Length: 2048, Digest: digest.Sum(data[1024:3072])},
		{AbsoluteOffset: 3072, Length: 2048, Digest: digest.Sum(data[3072:5120])},
		{AbsoluteOffset: 5120, Length: 2048, Digest: digest.Sum(data[5120:7168])},
	}
	backing := &testutil.CountingReaderAt{Data: data}
	cache, err := store.Open(store.Config{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	overlay, err := scasruntime.New(scasruntime.Config{Index: entries, Store: cache, Namespace: "tenant", Backing: backing})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 6144)
	if _, err := overlay.ReadAt(got, 1024); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data[1024:7168]) {
		t.Fatal("coalesced fallback returned wrong bytes")
	}
	if backing.Reads != 1 {
		t.Fatalf("backing reads=%d, want 1", backing.Reads)
	}
	metrics := overlay.Snapshot()
	if metrics.BackingReads != 1 || metrics.CacheMisses != 3 {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}
}

func TestAsyncPublisherPersistsAcceptedObject(t *testing.T) {
	cache, err := store.Open(store.Config{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	publisher := scasruntime.NewPublisher(cache, scasruntime.PublisherConfig{Workers: 1, QueueDepth: 2, MaxQueuedBytes: 1 << 20})
	data := testutil.RandomBytes(64*1024, 55)
	dg := digest.Sum(data)
	if !publisher.Submit("tenant", dg, data) {
		t.Fatal("publisher rejected available capacity")
	}
	if publisher.Submit("tenant", dg, data) {
		t.Fatal("publisher accepted duplicate in-flight object")
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}
	if !cache.Has("tenant", dg) {
		t.Fatal("accepted object was not published")
	}
	stats := publisher.Snapshot()
	if stats.Submitted != 1 || stats.Published != 1 || stats.Pending != 0 || stats.QueuedBytes != 0 {
		t.Fatalf("unexpected publisher stats: %+v", stats)
	}
}
