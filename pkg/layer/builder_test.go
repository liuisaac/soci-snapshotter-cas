package layer_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"testing"
	"time"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/internal/testutil"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/chunker"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/layer"
)

func TestBuildOffsetsAndDigests(t *testing.T) {
	large := testutil.RandomBytes(5*chunker.MiB+99, 21)
	tarBytes, err := testutil.BuildTar([]testutil.TarFile{
		{Name: "tiny.txt", Data: []byte("abc")},
		{Name: "small.bin", Data: testutil.RandomBytes(64*chunker.KiB, 22)},
		{Name: "large.bin", Data: large},
	})
	if err != nil {
		t.Fatal(err)
	}
	manifest, stats, err := layer.Build(bytes.NewReader(tarBytes), layer.Options{Chunker: chunker.DefaultConfig()})
	if err != nil {
		t.Fatal(err)
	}
	if stats.RegularFiles != 3 || stats.SkippedTiny != 1 || stats.WholeFiles != 1 || stats.ChunkedFiles != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if len(manifest.Files) != 3 || manifest.Files[0].Flags&index.FileSkippedTiny == 0 {
		t.Fatalf("unexpected files: %+v", manifest.Files)
	}
	for _, e := range manifest.Entries {
		payload := testutil.RequireRange(tarBytes, e.AbsoluteOffset, e.Length)
		if digest.Sum(payload) != e.Digest {
			t.Fatalf("digest mismatch at absolute offset %d", e.AbsoluteOffset)
		}
		f := manifest.Files[e.FileID]
		if e.AbsoluteOffset != f.PayloadOffset+e.FileOffset {
			t.Fatal("file-relative and absolute offsets disagree")
		}
	}
}

func TestFileScopedInvarianceAcrossOrderAndOtherEdits(t *testing.T) {
	stable := testutil.RandomBytes(20*chunker.MiB+777, 31)
	changed1 := testutil.RandomBytes(4*chunker.MiB, 32)
	changed2 := append([]byte{0x99}, changed1...)

	v1, err := testutil.BuildTar([]testutil.TarFile{
		{Name: "changed.bin", Data: changed1, ModTime: time.Unix(1, 0)},
		{Name: "stable.bin", Data: stable, ModTime: time.Unix(1, 0)},
	})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := testutil.BuildTar([]testutil.TarFile{
		{Name: "stable.bin", Data: stable, Mode: 0o755, ModTime: time.Unix(9999, 0)},
		{Name: "new.txt", Data: []byte("new metadata and content")},
		{Name: "changed.bin", Data: changed2},
	})
	if err != nil {
		t.Fatal(err)
	}

	m1, _, err := layer.Build(bytes.NewReader(v1), layer.Options{Chunker: chunker.DefaultConfig()})
	if err != nil {
		t.Fatal(err)
	}
	m2, _, err := layer.Build(bytes.NewReader(v2), layer.Options{Chunker: chunker.DefaultConfig()})
	if err != nil {
		t.Fatal(err)
	}
	d1 := digestsForPath(m1, "stable.bin")
	d2 := digestsForPath(m2, "stable.bin")
	if len(d1) == 0 || len(d1) != len(d2) {
		t.Fatalf("stable file chunk count changed: %d vs %d", len(d1), len(d2))
	}
	for i := range d1 {
		if d1[i] != d2[i] {
			t.Fatalf("stable file chunk %d changed after reorder/metadata/edit elsewhere", i)
		}
	}
}

func digestsForPath(m *index.Manifest, path string) []digest.Digest {
	for i, f := range m.Files {
		if f.Path != path {
			continue
		}
		var out []digest.Digest
		for _, e := range m.Entries {
			if e.FileID == uint32(i) {
				out = append(out, e.Digest)
			}
		}
		return out
	}
	return nil
}

func TestGzipAutoDetection(t *testing.T) {
	tarBytes, err := testutil.BuildTar([]testutil.TarFile{{Name: "a", Data: []byte("payload")}})
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	if _, err := gz.Write(tarBytes); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	r, closeFn, err := layer.OpenTarStream(bytes.NewReader(compressed.Bytes()), layer.CompressionAuto)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn()
	m, _, err := layer.Build(r, layer.Options{Chunker: chunker.DefaultConfig(), IncludeTiny: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Entries) != 1 {
		t.Fatalf("got %d entries", len(m.Entries))
	}
}

var _ = context.Background

func TestStreamingSinkMatchesDirectBuild(t *testing.T) {
	tarBytes, err := testutil.BuildTar([]testutil.TarFile{
		{Name: "a", Data: testutil.RandomBytes(3*chunker.MiB, 41)},
		{Name: "b", Data: testutil.RandomBytes(700*chunker.KiB, 42)},
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := layer.Options{Chunker: chunker.DefaultConfig(), IncludeTiny: true}
	direct, _, err := layer.Build(bytes.NewReader(tarBytes), opts)
	if err != nil {
		t.Fatal(err)
	}
	sink := layer.NewSink(opts)
	for start := 0; start < len(tarBytes); start += 7777 {
		end := start + 7777
		if end > len(tarBytes) {
			end = len(tarBytes)
		}
		if _, err := sink.Write(tarBytes[start:end]); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	streamed, _, err := sink.Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(streamed.Entries) != len(direct.Entries) || len(streamed.Files) != len(direct.Files) {
		t.Fatalf("stream/direct shape differs")
	}
	for i := range direct.Entries {
		if streamed.Entries[i] != direct.Entries[i] {
			t.Fatalf("entry %d differs", i)
		}
	}
}
