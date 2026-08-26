package store_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/store"
)

func TestPutOpenAndDigestGate(t *testing.T) {
	s, err := store.Open(store.Config{Root: t.TempDir(), VerifyOnOpen: true})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("verified payload")
	dg := digest.Sum(payload)
	if err := s.Put(context.Background(), "tenant-a", dg, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	obj, err := s.OpenObject("tenant-a", dg)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if _, err := obj.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	obj.Close()
	if !bytes.Equal(got, payload) {
		t.Fatal("cache returned different bytes")
	}
	wrong := digest.Sum([]byte("wrong"))
	if err := s.Put(context.Background(), "tenant-a", wrong, bytes.NewReader(payload), int64(len(payload))); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("expected digest rejection, got %v", err)
	}
}

func TestLRU2ProtectsRepeatedObject(t *testing.T) {
	now := time.Unix(1, 0)
	clock := func() time.Time { now = now.Add(time.Nanosecond); return now }
	s, err := store.Open(store.Config{Root: t.TempDir(), MaxBytes: 8, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, b, c := []byte("aaaa"), []byte("bbbb"), []byte("cccc")
	da, db, dc := digest.Sum(a), digest.Sum(b), digest.Sum(c)
	for dg, p := range map[digest.Digest][]byte{da: a, db: b} {
		if err := s.Put(ctx, "ns", dg, bytes.NewReader(p), 4); err != nil {
			t.Fatal(err)
		}
	}
	obj, err := s.OpenObject("ns", da)
	if err != nil {
		t.Fatal(err)
	}
	obj.Close() // second reference establishes A
	if err := s.Put(ctx, "ns", dc, bytes.NewReader(c), 4); err != nil {
		t.Fatal(err)
	}
	if !s.Has("ns", da) || s.Has("ns", db) || !s.Has("ns", dc) {
		t.Fatalf("unexpected LRU-2 residency: A=%v B=%v C=%v", s.Has("ns", da), s.Has("ns", db), s.Has("ns", dc))
	}
}

func TestNamespaceQuotaIsolation(t *testing.T) {
	s, err := store.Open(store.Config{Root: t.TempDir(), MaxBytes: 100, NamespaceMaxBytes: map[string]int64{"a": 4}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	p1, p2 := []byte("1111"), []byte("2222")
	if err := s.Put(ctx, "a", digest.Sum(p1), bytes.NewReader(p1), 4); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "a", digest.Sum(p2), bytes.NewReader(p2), 4); err != nil {
		t.Fatal(err)
	}
	stats := s.Snapshot()
	if stats.Namespaces["a"] > 4 {
		t.Fatalf("namespace exceeded quota: %+v", stats)
	}
}

func TestCorruptionDetectedAfterRestart(t *testing.T) {
	root := t.TempDir()
	payload := []byte("durable bytes")
	dg := digest.Sum(payload)
	s, err := store.Open(store.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), "ns", dg, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	var objectPath string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == dg.String() {
			objectPath = path
		}
		return nil
	})
	if objectPath == "" {
		t.Fatal("could not locate object")
	}
	if err := os.WriteFile(objectPath, []byte("corrupt bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	s2, err := store.Open(store.Config{Root: root, VerifyOnOpen: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s2.OpenObject("ns", dg); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("expected corruption, got %v", err)
	}
	if s2.Has("ns", dg) {
		t.Fatal("corrupt object remained resident")
	}
}

func TestPutRepairsSameSizeCorruptionAfterRestart(t *testing.T) {
	root := t.TempDir()
	payload := []byte("durable bytes")
	dg := digest.Sum(payload)
	s, err := store.Open(store.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), "ns", dg, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	var objectPath string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == dg.String() {
			objectPath = path
		}
		return nil
	})
	if objectPath == "" {
		t.Fatal("could not locate object")
	}
	corrupt := bytes.Repeat([]byte{'x'}, len(payload))
	if err := os.WriteFile(objectPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}

	// Reopen without VerifyOnOpen. Put is still a publication gate and must not
	// accept a same-size, unverified resident object without hashing it.
	s2, err := store.Open(store.Config{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.Put(context.Background(), "ns", dg, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	obj, err := s2.OpenObject("ns", dg)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if _, err := obj.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	_ = obj.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("Put did not repair corrupt resident object: got %q", got)
	}
}

func TestDescriptorCacheReusesAndBoundsOpenFiles(t *testing.T) {
	cache, err := store.Open(store.Config{Root: t.TempDir(), MaxOpenFiles: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	first := []byte("first cached object")
	second := []byte("second cached object")
	firstDigest, err := cache.PutBytes(context.Background(), "tenant", first)
	if err != nil {
		t.Fatal(err)
	}
	secondDigest, err := cache.PutBytes(context.Background(), "tenant", second)
	if err != nil {
		t.Fatal(err)
	}
	for _, dg := range []digest.Digest{firstDigest, firstDigest, secondDigest} {
		obj, err := cache.OpenObject("tenant", dg)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, obj.Size())
		if _, err := obj.ReadAt(buf, 0); err != nil {
			t.Fatal(err)
		}
		if err := obj.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if got := cache.Snapshot().OpenFiles; got != 1 {
		t.Fatalf("open descriptor count=%d, want 1", got)
	}
}
