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
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
)

func randBytes(seed int64, n int) []byte {
	r := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	r.Read(b)
	return b
}

// ---------- chunker ----------

func TestCutBoundsAndDeterminism(t *testing.T) {
	p := DefaultLargeParams
	data := randBytes(1, 16*MiB)
	var cuts []int
	off := 0
	for off < len(data) {
		n, ok := p.Cut(data[off:], true)
		if !ok || n <= 0 {
			t.Fatalf("no cut at %d", off)
		}
		if n > p.Max {
			t.Fatalf("chunk %d exceeds max", n)
		}
		if n < p.Min && off+n != len(data) {
			t.Fatalf("chunk %d below min and not last", n)
		}
		cuts = append(cuts, n)
		off += n
	}
	if len(cuts) < 4 {
		t.Fatalf("expected several chunks, got %d", len(cuts))
	}
	// same input, same cuts
	off = 0
	for _, c := range cuts {
		n, _ := p.Cut(data[off:], true)
		if n != c {
			t.Fatalf("non-deterministic cut at %d: %d vs %d", off, n, c)
		}
		off += n
	}
	// average size within 2x of target either way
	avg := len(data) / len(cuts)
	if avg < p.Target/2 || avg > p.Target*2 {
		t.Fatalf("average chunk %d far from target %d", avg, p.Target)
	}
}

func TestCutNeedsMoreData(t *testing.T) {
	p := ChunkerParams{Min: 1024, Target: 4096, Max: 16384}
	data := randBytes(2, 512)
	if n, ok := p.Cut(data, false); ok || n != 0 {
		t.Fatalf("expected need-more for short buffer, got %d %v", n, ok)
	}
	if n, ok := p.Cut(data, true); !ok || n != 512 {
		t.Fatalf("expected whole buffer at eof, got %d %v", n, ok)
	}
	if n, ok := p.Cut(randBytes(3, p.Max), false); !ok || n <= 0 || n > p.Max {
		t.Fatalf("buffer of max must always cut, got %d %v", n, ok)
	}
}

func chunkDigests(p ChunkerParams, data []byte) map[[32]byte]int {
	out := map[[32]byte]int{}
	off := 0
	for off < len(data) {
		n, _ := p.Cut(data[off:], true)
		out[sha256.Sum256(data[off:off+n])] = n
		off += n
	}
	return out
}

func TestCutResyncsAfterInsertion(t *testing.T) {
	p := DefaultLargeParams
	a := randBytes(4, 32*MiB)
	b := append(append(append([]byte{}, a[:5*MiB]...), []byte("inserted")...), a[5*MiB:]...)
	da, db := chunkDigests(p, a), chunkDigests(p, b)
	shared := 0
	for d, n := range db {
		if _, ok := da[d]; ok {
			shared += n
		}
	}
	if pct := 100 * shared / len(b); pct < 90 {
		t.Fatalf("expected >= 90%% reuse after one insertion, got %d%%", pct)
	}
}

func TestParamsValidate(t *testing.T) {
	bad := []ChunkerParams{{0, 1, 2}, {2, 1, 3}, {1, 2, 1}, {1, 3, 4}}
	for _, p := range bad {
		if p.Validate() == nil {
			t.Fatalf("expected error for %+v", p)
		}
	}
	if DefaultLargeParams.Validate() != nil || DefaultSmallParams.Validate() != nil {
		t.Fatal("defaults must validate")
	}
}

// ---------- tar fixtures ----------

type tarFile struct {
	name string
	data []byte
	typ  byte
}

// buildTar writes files and returns the tar bytes plus each regular file's
// payload offset computed independently of the builder.
func buildTar(t *testing.T, files []tarFile) ([]byte, map[string]uint64) {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	offsets := map[string]uint64{}
	for _, f := range files {
		typ := f.typ
		if typ == 0 {
			typ = tar.TypeReg
		}
		hdr := &tar.Header{Name: f.name, Mode: 0644, Size: int64(len(f.data)), Typeflag: typ, ModTime: time.Unix(0, 0)}
		if typ == tar.TypeDir {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if typ == tar.TypeReg {
			offsets[f.name] = uint64(buf.Len())
			if _, err := tw.Write(f.data); err != nil {
				t.Fatal(err)
			}
		}
	}
	tw.Close()
	return buf.Bytes(), offsets
}

func smallOpts() BuildOptions {
	o := DefaultBuildOptions()
	o.Large = ChunkerParams{Min: 4 * KiB, Target: 16 * KiB, Max: 64 * KiB}
	o.Small = ChunkerParams{Min: 512, Target: 2 * KiB, Max: 8 * KiB}
	o.WholeFileMax = 32 * KiB
	o.SmallFileMax = 1 * KiB
	o.LayerDigest = digest.FromString("layer")
	o.ZtocDigest = digest.FromString("ztoc")
	return o
}

// ---------- builder + index ----------

func TestBuildIndexCoversPayloadExactly(t *testing.T) {
	var files []tarFile
	files = append(files, tarFile{name: "dir/", typ: tar.TypeDir})
	for i := 0; i < 40; i++ { // tiny files: packed
		files = append(files, tarFile{name: "tiny" + string(rune('a'+i%26)) + string(rune('0'+i/26)), data: randBytes(int64(100+i), 100+i*13)})
	}
	files = append(files, tarFile{name: "mid", data: randBytes(200, 20*KiB)})        // whole-file
	files = append(files, tarFile{name: "big", data: randBytes(300, 300*KiB)})       // CDC
	files = append(files, tarFile{name: "link", typ: tar.TypeSymlink})               // ignored
	files = append(files, tarFile{name: "tiny-after", data: randBytes(400, 700)})    // packed, new stream after big
	files = append(files, tarFile{name: "dup-of-mid", data: randBytes(200, 20*KiB)}) // dedups with mid
	tarBytes, offsets := buildTar(t, files)

	m, err := BuildFromTar(bytes.NewReader(tarBytes), smallOpts())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := Marshal(m, false)
	if err != nil {
		t.Fatal(err)
	}
	ix, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if ix.LayerDigest() != digest.FromString("layer") || ix.ZtocDigest() != digest.FromString("ztoc") {
		t.Fatal("digests not preserved")
	}

	if ix.NumChunks() != uint64(len(m.Chunks)) {
		t.Fatal("chunk count mismatch")
	}
	// Every regular file's payload must be reconstructible from chunks.
	chunkData := map[uint32][]byte{}
	for i := uint64(0); i < ix.NumChunks(); i++ {
		chunkData[uint32(i)] = nil
	}
	// reconstruct chunk bytes from the tar using segments
	for i := uint64(0); i < ix.NumSegments(); i++ {
		s := ix.Segment(i)
		if s.IsMeta() {
			continue
		}
		c := ix.Chunk(uint64(s.Chunk))
		if chunkData[s.Chunk] == nil {
			chunkData[s.Chunk] = make([]byte, c.Size)
		}
		copy(chunkData[s.Chunk][s.COff:], tarBytes[s.UOff:s.End()])
	}
	for id, data := range chunkData {
		c := ix.Chunk(uint64(id))
		if sha256.Sum256(data) != c.Digest {
			t.Fatalf("chunk %d does not hash to its digest (flags %d)", id, c.Flags)
		}
	}
	var total uint64
	for _, f := range files {
		if f.typ != 0 && f.typ != tar.TypeReg {
			continue
		}
		start := offsets[f.name]
		end := start + uint64(len(f.data))
		total += uint64(len(f.data))
		segs, covered := ix.Lookup(start, end, nil)
		if !covered {
			t.Fatalf("file %s not covered", f.name)
		}
		var got []byte
		for _, s := range segs {
			lo, hi := s.UOff, s.End()
			if lo < start {
				lo = start
			}
			if hi > end {
				hi = end
			}
			got = append(got, chunkData[s.Chunk][s.COff+uint32(lo-s.UOff):s.COff+uint32(hi-s.UOff)]...)
		}
		if !bytes.Equal(got, f.data) {
			t.Fatalf("file %s reconstructed incorrectly", f.name)
		}
	}
	if ix.PayloadBytes() != total {
		t.Fatalf("payload bytes %d != %d", ix.PayloadBytes(), total)
	}
	// dedup within layer: mid and dup-of-mid share a chunk
	sm, _ := ix.Lookup(offsets["mid"], offsets["mid"]+1, nil)
	sd, _ := ix.Lookup(offsets["dup-of-mid"], offsets["dup-of-mid"]+1, nil)
	if sm[0].Chunk != sd[0].Chunk {
		t.Fatal("identical files must share a chunk")
	}
	if ix.Chunk(uint64(sm[0].Chunk)).Flags&ChunkWholeFile == 0 {
		t.Fatal("mid must be a whole-file chunk")
	}
	// The whole archive is covered: headers, padding and trailer are meta chunks.
	if _, covered := ix.Lookup(0, uint64(len(tarBytes)), nil); !covered {
		t.Fatal("entire tar must be covered")
	}
	hdrSegs, _ := ix.Lookup(0, 512, nil)
	if len(hdrSegs) != 1 || !hdrSegs[0].IsMeta() {
		t.Fatalf("first tar header must be a meta segment, got %+v", hdrSegs)
	}
	if !bytes.Equal(ix.Meta(hdrSegs[0].COff, 512), tarBytes[:512]) {
		t.Fatal("meta section must carry the raw header bytes")
	}
	if ix.MetaBytes() != uint64(len(tarBytes))-ix.PayloadBytes() {
		t.Fatalf("meta bytes %d + payload %d != tar %d", ix.MetaBytes(), ix.PayloadBytes(), len(tarBytes))
	}
	if ix.UncompressedSize() != uint64(len(tarBytes)) {
		t.Fatalf("uncompressed size %d != %d", ix.UncompressedSize(), len(tarBytes))
	}
	// Every chunk is reassembled exactly from ChunkSegments.
	for id := uint64(0); id < ix.NumChunks(); id++ {
		c := ix.Chunk(id)
		segs := ix.ChunkSegments(uint32(id), nil)
		data := make([]byte, c.Size)
		var next uint32
		for _, s := range segs {
			if s.COff != next {
				t.Fatalf("chunk %d segments not contiguous in chunk offsets", id)
			}
			copy(data[s.COff:], tarBytes[s.UOff:s.End()])
			next += s.Len
		}
		if next != c.Size || sha256.Sum256(data) != c.Digest {
			t.Fatalf("chunk %d (flags %d) not reassembled from ChunkSegments", id, c.Flags)
		}
	}
	// The CDC'd big file spans several chunks.
	first, last, covered := ix.Range(offsets["big"], offsets["big"]+300*KiB)
	if !covered || last-first < 2 {
		t.Fatalf("big file should be split into several segments, got %d", last-first)
	}
	// Consecutive tiny files share a packed chunk.
	pf, _, _ := ix.Range(offsets["tinya0"], offsets["tinya0"]+1)
	packed := ix.ChunkSegments(ix.Segment(pf).Chunk, nil)
	if len(packed) < 2 {
		t.Fatalf("packed chunk should hold several files, got %d segments", len(packed))
	}
}

func TestIndexRejectsCorruption(t *testing.T) {
	tarBytes, _ := buildTar(t, []tarFile{{name: "a", data: randBytes(1, 5000)}})
	m, _ := BuildFromTar(bytes.NewReader(tarBytes), smallOpts())
	raw, _ := Marshal(m, false)
	bad := append([]byte{}, raw...)
	bad[headerSize+3] ^= 1
	if _, err := Parse(bad); !errors.Is(err, ErrCorruptIndex) {
		t.Fatalf("expected corrupt index, got %v", err)
	}
	if _, err := Parse(raw[:len(raw)-1]); !errors.Is(err, ErrCorruptIndex) {
		t.Fatalf("expected corrupt index for truncation, got %v", err)
	}
	h, err := ParseHeader(raw)
	if err != nil || h.ChunkCount != uint64(len(m.Chunks)) {
		t.Fatalf("header parse: %v %+v", err, h)
	}
}

func TestOpenFileMmap(t *testing.T) {
	tarBytes, offsets := buildTar(t, []tarFile{{name: "a", data: randBytes(1, 50*KiB)}})
	m, _ := BuildFromTar(bytes.NewReader(tarBytes), smallOpts())
	raw, _ := Marshal(m, false)
	p := filepath.Join(t.TempDir(), "idx")
	os.WriteFile(p, raw, 0600)
	ix, err := OpenFile(p)
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	if _, covered := ix.Lookup(offsets["a"], offsets["a"]+50*KiB, nil); !covered {
		t.Fatal("not covered")
	}
}

func TestReuseAcrossRebuild(t *testing.T) {
	// Same payloads, different mtimes/order/neighbours: chunk digests must match.
	files := []tarFile{{name: "a", data: randBytes(1, 40*KiB)}, {name: "b", data: randBytes(2, 200*KiB)}}
	for i := 0; i < 30; i++ {
		files = append(files, tarFile{name: "t" + string(rune('a'+i)), data: randBytes(int64(50+i), 300)})
	}
	tarA, _ := buildTar(t, files)
	// rebuild: a new file first, a modified big file, same tiny run
	files2 := append([]tarFile{{name: "new", data: randBytes(9, 3000)}}, files...)
	files2[2].data = append(append([]byte{}, files[1].data[:100*KiB]...), append([]byte("x"), files[1].data[100*KiB:]...)...)
	tarB, _ := buildTar(t, files2)
	ma, _ := BuildFromTar(bytes.NewReader(tarA), smallOpts())
	mb, _ := BuildFromTar(bytes.NewReader(tarB), smallOpts())
	seen := map[[32]byte]struct{}{}
	for _, c := range ma.Chunks {
		seen[c.Digest] = struct{}{}
	}
	var shared, total uint64
	for _, c := range mb.Chunks {
		total += uint64(c.Size)
		if _, ok := seen[c.Digest]; ok {
			shared += uint64(c.Size)
		}
	}
	if pct := 100 * shared / total; pct < 70 {
		t.Fatalf("expected most bytes reused after rebuild, got %d%%", pct)
	}
}

// ---------- store ----------

// openTestStore opens a snapshot-retention store with the given retained cap,
// or a mount-retention store when maxBytes == 0.
func openTestStore(t *testing.T, maxBytes int64) *Store {
	t.Helper()
	cfg := StoreConfig{Root: t.TempDir(), MaxBytes: maxBytes, Retention: RetentionSnapshot}
	if maxBytes == 0 {
		cfg.Retention = RetentionMount
	}
	s, err := OpenStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func obj(seed int64, n int) ([32]byte, []byte) {
	b := randBytes(seed, n)
	return sha256.Sum256(b), b
}

func TestStorePublishVerifiesAndDedups(t *testing.T) {
	s := openTestStore(t, 10*MiB)
	d, b := obj(1, 1000)
	if err := s.Publish(d, b[:999]); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("expected digest mismatch, got %v", err)
	}
	// nobody knows the chunk: publishing it is a no-op drop
	if err := s.Publish(d, b); err != nil || s.Has(d) {
		t.Fatalf("unreferenced publish must be dropped: %v", err)
	}
	s.Pin("L", [][32]byte{d})
	if err := s.Publish(d, b); err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(d, b); err != nil {
		t.Fatal(err)
	}
	st := s.Stats()
	if st.Objects != 1 || st.TotalBytes != 1000 || st.PinnedBytes != 1000 || st.KnownLayers != 1 {
		t.Fatalf("stats %+v", st)
	}
	h, err := s.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 1000)
	if _, err := h.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	h.Close()
	if !bytes.Equal(got, b) {
		t.Fatal("content mismatch")
	}
	if s.Stats().OpenFiles != 1 {
		t.Fatal("descriptor should be cached")
	}
}

func TestStoreMountRetentionDropsOnUnpin(t *testing.T) {
	s := openTestStore(t, 0)
	d, b := obj(1, 1000)
	if err := s.Pin("layer1", [][32]byte{d}); err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(d, b); err != nil {
		t.Fatal(err)
	}
	if !s.Has(d) || s.Stats().PinnedBytes != 1000 {
		t.Fatal("pinned chunk must be resident")
	}
	s.Pin("layer2", [][32]byte{d})
	s.Unpin("layer1")
	if !s.Has(d) {
		t.Fatal("still pinned by layer2")
	}
	s.Unpin("layer2")
	if s.Has(d) || s.Stats().TotalBytes != 0 {
		t.Fatal("mount retention must delete on last unpin")
	}
	// the layers are still known; re-attaching does not count a new hit
	s.Pin("layer1", [][32]byte{d})
	s.Publish(d, b)
	s.Forget("layer2")
	s.Unpin("layer1")
	s.Forget("layer1")
	if st := s.Stats(); st.KnownLayers != 0 || st.Objects != 0 {
		t.Fatalf("stats after forget %+v", st)
	}
}

func TestStoreSnapshotRetentionAndEvictionOrder(t *testing.T) {
	s := openTestStore(t, 10_000)
	s.cfg.LowWatermarkBytes = 4_000
	clock := time.Unix(1000, 0)
	s.now = func() time.Time { return clock }

	// four 2000-byte objects: A protected (2 layers), B,C,D probation
	dA, bA := obj(1, 2000)
	dB, bB := obj(2, 2000)
	dC, bC := obj(3, 2000)
	dD, bD := obj(4, 2000)
	s.Pin("L1", [][32]byte{dA, dB})
	s.Pin("L2", [][32]byte{dA, dC})
	s.Pin("L3", [][32]byte{dD})
	for _, o := range []struct {
		d [32]byte
		b []byte
	}{{dA, bA}, {dB, bB}, {dC, bC}, {dD, bD}} {
		if err := s.Publish(o.d, o.b); err != nil {
			t.Fatal(err)
		}
	}
	s.Unpin("L3")
	clock = clock.Add(time.Second)
	s.Unpin("L1")
	clock = clock.Add(time.Second)
	s.Unpin("L2")
	if st := s.Stats(); st.PinnedBytes != 0 || st.RetainedBytes != 8000 {
		t.Fatalf("stats %+v", st)
	}
	v, _ := s.Victims(10)
	want := [][32]byte{dD, dB, dC, dA} // probation oldest-first, then protected
	for i, w := range want {
		if v[i].Digest != w {
			t.Fatalf("victim %d wrong", i)
		}
	}
	// A new layer pins and publishes 3000 bytes: pinned bytes never count
	// against the cap, so nothing is evicted by the publish itself...
	dE, bE := obj(5, 3000)
	s.Pin("L4", [][32]byte{dE})
	if err := s.Publish(dE, bE); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Evictions != 0 || st.RetainedBytes != 8000 {
		t.Fatalf("pinned publish must not evict: %+v", st)
	}
	// ...but releasing it pushes the retained tier to 11000 > 10000: evict
	// to the 4000 watermark in order: probation D, B, C, then E (probation,
	// released last); protected A survives.
	s.Unpin("L4")
	if s.Has(dD) || s.Has(dB) || s.Has(dC) || s.Has(dE) {
		t.Fatal("probation must be evicted first, oldest release first")
	}
	if !s.Has(dA) {
		t.Fatal("protected chunk evicted before probation ones")
	}
	if st := s.Stats(); st.Evictions != 4 || st.RetainedBytes != 2000 {
		t.Fatalf("stats %+v", st)
	}
	// containerd removes L1 and L2's snapshots: A has no known layer left
	s.Forget("L1")
	if !s.Has(dA) {
		t.Fatal("A still known by L2")
	}
	s.Forget("L2")
	if s.Has(dA) {
		t.Fatal("A must be deleted once no snapshot references it")
	}
	if st := s.Stats(); st.KnownLayers != 2 || st.RetainedBytes != 0 {
		t.Fatalf("stats %+v", st)
	}
	// re-attaching a known layer is not a new hit; a new layer is
	s.Pin("L3", [][32]byte{dD})
	s.Pin("L5", [][32]byte{dD})
	s.Publish(dD, bD)
	s.Unpin("L3")
	s.Unpin("L5")
	v, _ = s.Victims(10)
	var hits uint32
	for _, x := range v {
		if x.Digest == dD {
			hits = x.Hits
		}
	}
	if hits != 2 {
		t.Fatalf("D should have exactly 2 distinct-layer hits, got %d", hits)
	}
}

func TestStorePinnedIsNeverRefused(t *testing.T) {
	s := openTestStore(t, 3000)
	d1, b1 := obj(1, 2000)
	d2, b2 := obj(2, 2000)
	s.Pin("L", [][32]byte{d1, d2})
	if err := s.Publish(d1, b1); err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(d2, b2); err != nil {
		t.Fatalf("pinned publish must never be refused by the retained cap: %v", err)
	}
	if st := s.Stats(); st.PinnedBytes != 4000 || st.SkippedFull != 0 {
		t.Fatalf("stats %+v", st)
	}
	// releasing 4000 into a 3000 cap evicts to the watermark
	s.Unpin("L")
	if st := s.Stats(); st.RetainedBytes > 3000 || st.Evictions == 0 {
		t.Fatalf("cap not enforced on release %+v", st)
	}
	// a retained (unpinned) publish larger than the cap is refused
	dBig, bBig := obj(3, 5000)
	s.Pin("M", [][32]byte{dBig})
	s.Unpin("M")
	if err := s.Publish(dBig, bBig); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("expected store full, got %v", err)
	}
	if s.Stats().SkippedFull != 1 {
		t.Fatal("skip not counted")
	}
}

func TestStoreReopenReconciles(t *testing.T) {
	root := t.TempDir()
	s, err := OpenStore(StoreConfig{Root: root, MaxBytes: 1 * MiB, Retention: RetentionSnapshot})
	if err != nil {
		t.Fatal(err)
	}
	d1, b1 := obj(1, 1000)
	d2, b2 := obj(2, 1000)
	d3, b3 := obj(3, 700)
	s.Pin("L", [][32]byte{d1, d2})
	s.Publish(d1, b1)
	s.Publish(d2, b2)
	// orphan file nobody references, and a stale tmp file
	os.MkdirAll(filepath.Dir(s.Path(d3)), 0700)
	os.WriteFile(s.Path(d3), b3, 0600)
	os.WriteFile(filepath.Join(root, "tmp", "publish-stale"), []byte("x"), 0600)
	// record without file
	os.Remove(s.Path(d2))
	s.Close()

	s, err = OpenStore(StoreConfig{Root: root, MaxBytes: 1 * MiB, Retention: RetentionSnapshot})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	st := s.Stats()
	if st.PinnedBytes != 0 || st.KnownLayers != 1 {
		t.Fatalf("pins must be reset and layers kept on reopen: %+v", st)
	}
	if st.Objects != 1 || st.TotalBytes != 1000 {
		t.Fatalf("expected only d1 accounted, got %+v", st)
	}
	if ents, _ := os.ReadDir(filepath.Join(root, "tmp")); len(ents) != 0 {
		t.Fatal("tmp not cleaned")
	}
	if !s.Has(d1) || s.Has(d2) || s.Has(d3) {
		t.Fatal("wrong residency after reconcile")
	}
	// the layer is still known: re-attach pins d1 without counting a hit
	s.Pin("L", [][32]byte{d1, d2})
	s.Unpin("L")
	v, _ := s.Victims(10)
	if len(v) != 1 || v[0].Digest != d1 || v[0].Hits != 1 {
		t.Fatalf("victims %+v", v)
	}
}

func TestStoreReopenWithMountRetentionDropsEverything(t *testing.T) {
	root := t.TempDir()
	s, _ := OpenStore(StoreConfig{Root: root, MaxBytes: 1 * MiB, Retention: RetentionSnapshot})
	d1, b1 := obj(1, 1000)
	s.Pin("L", [][32]byte{d1})
	s.Publish(d1, b1)
	s.Unpin("L")
	s.Close()
	s, err := OpenStore(StoreConfig{Root: root, Retention: RetentionMount})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Has(d1) || s.Stats().TotalBytes != 0 {
		t.Fatal("mount retention must drop retained content on open")
	}
}

func TestStoreDeleteAndPrune(t *testing.T) {
	s := openTestStore(t, 1*MiB)
	d1, b1 := obj(1, 1000)
	d2, b2 := obj(2, 1000)
	s.Pin("L", [][32]byte{d1})
	s.Pin("M", [][32]byte{d2})
	s.Publish(d1, b1)
	s.Publish(d2, b2)
	s.Unpin("M")
	if err := s.Delete(d1); err != nil || s.Has(d1) {
		t.Fatal("delete pinned")
	}
	if st := s.Stats(); st.PinnedBytes != 0 || st.TotalBytes != 1000 {
		t.Fatalf("stats after delete %+v", st)
	}
	// republish keeps the pin
	s.Publish(d1, b1)
	if st := s.Stats(); st.PinnedBytes != 1000 {
		t.Fatalf("pin lost after republish %+v", st)
	}
	freed, err := s.Prune(0)
	if err != nil || freed != 1000 || s.Has(d2) || !s.Has(d1) {
		t.Fatalf("prune: freed %d err %v", freed, err)
	}
}

// ---------- publisher ----------

func TestPublisherQueueAndDedup(t *testing.T) {
	s := openTestStore(t, 10*MiB)
	p := NewPublisher(s, 2, 4000)
	d1, b1 := obj(1, 3000)
	s.Pin("L", [][32]byte{d1})
	done := make(chan error, 4)
	cb := func(err error) { done <- err }
	if err := p.Submit(d1, b1, cb); err != nil {
		t.Fatal(err)
	}
	// duplicate coalesces
	if err := p.Submit(d1, b1, cb); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	p.Close()
	if !s.Has(d1) {
		t.Fatal("not published")
	}
	if st := p.Stats(); st.Published != 1 {
		t.Fatalf("stats %+v", st)
	}
	// queue full: block the worker with a closed store? simpler: tiny queue, many submits
	s2 := openTestStore(t, 10*MiB)
	p2 := NewPublisher(s2, 1, 100)
	var drops int
	for i := 0; i < 50; i++ {
		d, b := obj(int64(100+i), 400)
		if err := p2.Submit(d, b, nil); errors.Is(err, ErrQueueFull) {
			drops++
		}
	}
	p2.Close()
	if drops == 0 {
		t.Fatal("expected drops with a 100-byte queue")
	}
	if p2.Stats().Dropped != int64(drops) {
		t.Fatal("drop counter mismatch")
	}
}

func TestExpandArtifactForm(t *testing.T) {
	tarBytes, _ := buildTar(t, []tarFile{{name: "a", data: randBytes(1, 40*KiB)}, {name: "b", data: randBytes(2, 300)}})
	opts := smallOpts()
	opts.Blocks = []Block{{In: 10, Out: 0}, {In: 5000, Out: 20000, Bits: 3}, {In: 9000, Out: 41000}}
	opts.CompressedSize = 12000
	m, err := BuildFromTar(bytes.NewReader(tarBytes), opts)
	if err != nil {
		t.Fatal(err)
	}
	art, err := Marshal(m, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Parse(art); !errors.Is(err, ErrCorruptIndex) {
		t.Fatalf("artifact form must not parse directly, got %v", err)
	}
	h, err := ParseHeader(art)
	if err != nil || h.MetaBytes != uint64(len(m.Meta)) || h.BlockCount != 3 {
		t.Fatalf("header %+v %v", h, err)
	}
	rt, err := Expand(art)
	if err != nil {
		t.Fatal(err)
	}
	ix, err := Parse(rt)
	if err != nil {
		t.Fatal(err)
	}
	if ix.MetaBytes() != uint64(len(m.Meta)) || !bytes.Equal(ix.Meta(0, 512), tarBytes[:512]) {
		t.Fatal("meta not restored by Expand")
	}
	if len(art) >= len(rt) {
		t.Fatalf("artifact (%d) should be smaller than runtime form (%d)", len(art), len(rt))
	}
	// runtime form is idempotent under Expand
	if again, err := Expand(rt); err != nil || len(again) != len(rt) {
		t.Fatal("Expand of runtime form must be identity")
	}
	// blocks
	if ix.NumBlocks() != 3 || ix.CompressedSize() != 12000 {
		t.Fatal("blocks not preserved")
	}
	if i, ok := ix.BlockContaining(25000); !ok || i != 1 {
		t.Fatalf("BlockContaining(25000) = %d %v", i, ok)
	}
	if i, _ := ix.BlockContaining(0); i != 0 {
		t.Fatal("offset 0 must be block 0")
	}
	if i, _ := ix.BlockContaining(41000); i != 2 {
		t.Fatal("offset 41000 must be block 2")
	}
	cs, ce, us, ue := ix.BlockRange(1, 1)
	if cs != 4999 || ce != 9000 || us != 20000 || ue != 41000 {
		t.Fatalf("BlockRange(1,1) = %d %d %d %d", cs, ce, us, ue)
	}
	cs, ce, us, ue = ix.BlockRange(1, 2)
	if cs != 4999 || ce != 12000 || us != 20000 || ue != ix.UncompressedSize() {
		t.Fatalf("BlockRange(1,2) = %d %d %d %d", cs, ce, us, ue)
	}
	// a corrupted artifact is rejected before expansion
	bad := append([]byte{}, art...)
	bad[headerSize+1] ^= 0xff
	if _, err := Expand(bad); !errors.Is(err, ErrCorruptIndex) {
		t.Fatalf("expected corrupt, got %v", err)
	}
}
