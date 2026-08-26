package index_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
)

func sampleManifest() *index.Manifest {
	a := []byte("aaaa")
	b := []byte("bbbbbb")
	return &index.Manifest{
		LayerDigest: digest.Sum([]byte("layer")),
		ZTOCDigest:  digest.Sum([]byte("ztoc")),
		Files: []index.File{
			{Path: "a", PayloadOffset: 512, PayloadSize: 4, FirstEntry: 0, EntryCount: 1, Mode: 0o644, Flags: index.FileRegular | index.FileWholeObject},
			{Path: "b", PayloadOffset: 1536, PayloadSize: 6, FirstEntry: 1, EntryCount: 1, Mode: 0o755, Flags: index.FileRegular | index.FileWholeObject},
		},
		Entries: []index.Entry{
			{AbsoluteOffset: 512, FileOffset: 0, Length: 4, FileID: 0, Digest: digest.Sum(a), Flags: 1},
			{AbsoluteOffset: 1536, FileOffset: 0, Length: 6, FileID: 1, Digest: digest.Sum(b), Flags: 1},
		},
	}
}

func TestRoundTripAndSparseLookup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "layer.scasidx")
	m := sampleManifest()
	if err := index.WriteFile(path, m); err != nil {
		t.Fatal(err)
	}
	r, err := index.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.EntryCount() != 2 || r.FileCount() != 2 || r.IndexedBytes() != 10 {
		t.Fatalf("bad summary: %d %d %d", r.EntryCount(), r.FileCount(), r.IndexedBytes())
	}
	if r.FileAt(1).Path != "b" || r.EntryAt(0).Digest != m.Entries[0].Digest {
		t.Fatal("round trip mismatch")
	}
	got := r.Lookup(500, 1600)
	if len(got) != 2 {
		t.Fatalf("lookup returned %d entries", len(got))
	}
	if r.LayerDigest() != m.LayerDigest || r.ZTOCDigest() != m.ZTOCDigest {
		t.Fatal("binding digests changed")
	}
}

func TestChecksumDetectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "layer.scasidx")
	if err := index.WriteFile(path, sampleManifest()); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 0xff
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := index.Open(path); err == nil {
		t.Fatal("corrupt index opened successfully")
	}
}
