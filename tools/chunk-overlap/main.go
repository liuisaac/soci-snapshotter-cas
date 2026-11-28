// Command chunkoverlap measures how many bytes of image B already exist in
// image A under the chunking policy of the content-addressed chunk cache
// design, after removing the layers containerd already shares by chainID.
//
// It streams every layer from the registry, decompresses it, walks the tar,
// and hashes file payloads into chunks. Nothing is written to disk.
//
// Chunking policy (docs/design-docs/chunk-cache/README.md, section 5):
//   - only regular-file payload bytes are chunked; every other tar byte
//     (headers, padding, PAX records, trailer) is "meta"
//   - files >= 16 KiB and <= 1 MiB: one chunk per file
//   - files > 1 MiB: FastCDC min/avg/max 128 KiB / 512 KiB / 2 MiB, restarted per file
//   - files < 16 KiB: payloads concatenated in tar order within a layer,
//     FastCDC 16 KiB / 64 KiB / 256 KiB
package main

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/klauspost/compress/zstd"
)

const (
	smallFileMax = 16 << 10
	wholeFileMax = 1 << 20
	fixedSize    = 512 << 10 // fixed-size control for files > 1 MiB
)

var (
	largeCDC = newCDC(128<<10, 512<<10, 2<<20)
	smallCDC = newCDC(16<<10, 64<<10, 256<<10)
)

// ---------------------------------------------------------------- FastCDC

// gear is the 256-entry table FastCDC rolls over. It is derived from SHA-256
// so anyone can regenerate it; the exact values do not matter for reuse
// measurement as long as A and B are chunked with the same table.
var gear = func() (g [256]uint64) {
	for i := range g {
		s := sha256.Sum256([]byte{byte(i)})
		g[i] = binary.LittleEndian.Uint64(s[:8])
	}
	return
}()

type cdc struct {
	min, avg, max int
	maskS, maskL  uint64 // normalized chunking, level 2
}

func newCDC(min, avg, max int) cdc {
	bits := 0
	for 1<<bits < avg {
		bits++
	}
	return cdc{min: min, avg: avg, max: max, maskS: mask(bits + 2), maskL: mask(bits - 2)}
}

// mask spreads n one-bits over the high half of a 64-bit word, as in the
// FastCDC paper, so the gear hash's best-mixed bits decide the cut.
func mask(n int) uint64 {
	var m uint64
	for i := 0; i < n; i++ {
		m |= 1 << (63 - 2*i)
	}
	return m
}

// cut returns the length of the next chunk at the start of b. If eof is false
// and b is shorter than max, it may return 0, meaning "need more data".
func (c cdc) cut(b []byte, eof bool) int {
	n := len(b)
	if n <= c.min {
		if eof {
			return n
		}
		return 0
	}
	if n > c.max {
		n = c.max
	}
	norm := c.avg
	if norm > n {
		norm = n
	}
	var h uint64
	i := c.min
	for ; i < norm; i++ {
		h = (h << 1) + gear[b[i]]
		if h&c.maskS == 0 {
			return i + 1
		}
	}
	for ; i < n; i++ {
		h = (h << 1) + gear[b[i]]
		if h&c.maskL == 0 {
			return i + 1
		}
	}
	if n == c.max || eof {
		return n
	}
	return 0
}

// piece is a run of payload bytes at an offset in the layer's tar stream.
type piece struct{ uoff, n int64 }

// stream feeds bytes through a cdc and emits finished chunks along with the
// tar offsets their bytes came from (a packed chunk spans several files).
type stream struct {
	c      cdc
	buf    []byte
	pieces []piece
	emit   func([]byte, []piece)
}

func (s *stream) write(p []byte, uoff int64) {
	if len(p) == 0 {
		return
	}
	s.buf = append(s.buf, p...)
	if k := len(s.pieces); k > 0 && s.pieces[k-1].uoff+s.pieces[k-1].n == uoff {
		s.pieces[k-1].n += int64(len(p))
	} else {
		s.pieces = append(s.pieces, piece{uoff, int64(len(p))})
	}
	for len(s.buf) >= s.c.max {
		s.cutAt(s.c.cut(s.buf, false))
	}
}

func (s *stream) flush() {
	for len(s.buf) > 0 {
		s.cutAt(s.c.cut(s.buf, true))
	}
}

func (s *stream) cutAt(n int) {
	var in []piece
	left := int64(n)
	for left > 0 {
		p := s.pieces[0]
		if p.n <= left {
			in = append(in, p)
			s.pieces = s.pieces[1:]
			left -= p.n
			continue
		}
		in = append(in, piece{p.uoff, left})
		s.pieces[0] = piece{p.uoff + left, p.n - left}
		left = 0
	}
	s.emit(s.buf[:n], in)
	s.buf = append(s.buf[:0], s.buf[n:]...)
	s.pieces = append([]piece(nil), s.pieces...)
}

// ---------------------------------------------------------------- zstd at rest

var (
	zenc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(runtime.GOMAXPROCS(0)))
	zdec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(runtime.GOMAXPROCS(0)))

	// CPU cost counters, summed over all goroutines (wall time per call, so
	// they include some scheduling contention; treat as an upper bound).
	hashNanos, zencNanos, zdecNanos atomic.Int64
	hashBytes, zencBytes            atomic.Int64
)

// zstdSize compresses one chunk the way a store would at rest, checks that
// it round-trips, and returns the compressed size.
func zstdSize(b []byte) int64 {
	t := time.Now()
	z := zenc.EncodeAll(b, make([]byte, 0, len(b)/2))
	zencNanos.Add(int64(time.Since(t)))
	zencBytes.Add(int64(len(b)))
	t = time.Now()
	out, err := zdec.DecodeAll(z, make([]byte, 0, len(b)))
	zdecNanos.Add(int64(time.Since(t)))
	if err != nil || len(out) != len(b) {
		log.Fatalf("zstd round trip failed: %v", err)
	}
	return int64(len(z))
}

// ---------------------------------------------------------------- layers

type digestT = [32]byte

// layerStats is what one decompressed layer contributes.
type layerStats struct {
	TarBytes     int64 // uncompressed tar stream length
	PayloadBytes int64 // regular-file payload bytes (the chunked domain)
	MetaBytes    int64 // TarBytes - PayloadBytes
	MetaZstd     int64 // meta bytes compressed with zstd in one stream
	Files        int64
	chunks       []chunkRef // in order, with duplicates
	// Inputs for the alternative policies (see policies below). Files of
	// 16 KiB to 1 MiB are one object under every policy, so only the small
	// and large files need extra objects.
	smallWhole []chunkRef // one object per file < 16 KiB
	largeWhole []chunkRef // one object per file > 1 MiB
	largeFixed []chunkRef // files > 1 MiB cut every 512 KiB
	payload    []piece    // every payload run, in tar order
}

type chunkRef struct {
	d      digestT
	size   int64
	zsize  int64
	pieces []piece
	kind   int // kindPacked, kindWhole or kindLargeCDC
}

const (
	kindPacked   = iota // part of the packed small-file stream
	kindWhole           // a whole 16 KiB - 1 MiB file
	kindLargeCDC        // FastCDC piece of a > 1 MiB file
)

// countingReader tracks how many tar bytes were consumed and copies every
// non-payload byte to meta, so meta can be compressed the way the index
// artifact would carry it. skip is the number of upcoming payload bytes.
type countingReader struct {
	r    io.Reader
	n    int64
	skip int64
	meta io.Writer
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	b := p[:n]
	if c.skip > 0 {
		k := min(c.skip, int64(len(b)))
		c.skip -= k
		b = b[k:]
	}
	if len(b) > 0 {
		c.meta.Write(b)
	}
	return n, err
}

type countWriter struct{ n int64 }

func (w *countWriter) Write(p []byte) (int, error) { w.n += int64(len(p)); return len(p), nil }

func chunkLayer(l v1.Layer) (*layerStats, error) {
	rc, err := l.Uncompressed()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	metaOut := &countWriter{}
	metaZ, err := zstd.NewWriter(metaOut, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	cr := &countingReader{r: rc, meta: metaZ}
	st := &layerStats{}
	kind := kindPacked
	emit := func(b []byte, ps []piece) {
		t := time.Now()
		d := sha256.Sum256(b)
		hashNanos.Add(int64(time.Since(t)))
		hashBytes.Add(int64(len(b)))
		st.chunks = append(st.chunks, chunkRef{d: d, size: int64(len(b)), zsize: zstdSize(b), pieces: ps, kind: kind})
	}
	small := &stream{c: smallCDC, emit: emit}
	tr := tar.NewReader(cr)
	buf := make([]byte, 1<<20)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA {
			continue
		}
		// archive/tar reads straight from cr without read-ahead, so this is
		// the offset of the file's first payload byte in the tar stream.
		off := cr.n
		cr.skip = h.Size
		st.Files++
		st.PayloadBytes += h.Size
		if h.Size > 0 {
			st.payload = append(st.payload, piece{off, h.Size})
		}
		switch {
		case h.Size < smallFileMax:
			b, err := io.ReadAll(tr)
			if err != nil {
				return nil, err
			}
			kind = kindPacked
			small.write(b, off)
			if len(b) > 0 {
				st.smallWhole = append(st.smallWhole, chunkRef{d: sha256.Sum256(b), size: int64(len(b))})
			}
		case h.Size <= wholeFileMax:
			b, err := io.ReadAll(tr)
			if err != nil {
				return nil, err
			}
			kind = kindWhole
			emit(b, []piece{{off, int64(len(b))}})
		default:
			large := &stream{c: largeCDC, emit: func(b []byte, ps []piece) { kind = kindLargeCDC; emit(b, ps) }}
			whole, fixed := sha256.New(), sha256.New()
			var fixedN int64
			cutFixed := func() {
				var d digestT
				fixed.Sum(d[:0])
				st.largeFixed = append(st.largeFixed, chunkRef{d: d, size: fixedN})
				fixed.Reset()
				fixedN = 0
			}
			pos := off
			for {
				n, err := tr.Read(buf)
				large.write(buf[:n], pos)
				whole.Write(buf[:n])
				for p := buf[:n]; len(p) > 0; {
					k := min(int64(len(p)), fixedSize-fixedN)
					fixed.Write(p[:k])
					fixedN += k
					p = p[k:]
					if fixedN == fixedSize {
						cutFixed()
					}
				}
				pos += int64(n)
				if err == io.EOF {
					break
				}
				if err != nil {
					return nil, err
				}
			}
			large.flush()
			if fixedN > 0 {
				cutFixed()
			}
			var d digestT
			whole.Sum(d[:0])
			st.largeWhole = append(st.largeWhole, chunkRef{d: d, size: h.Size})
		}
	}
	kind = kindPacked
	small.flush()
	// drain the trailer and any padding so TarBytes is the full stream
	if _, err := io.Copy(io.Discard, cr); err != nil {
		return nil, err
	}
	st.TarBytes = cr.n
	st.MetaBytes = st.TarBytes - st.PayloadBytes
	if err := metaZ.Close(); err != nil {
		return nil, err
	}
	st.MetaZstd = metaOut.n
	return st, nil
}

// ---------------------------------------------------------------- fetch granularity

// granularities at which a fetch can start and stop. 4 MiB is today's span
// size; smaller ones stand in for smaller spans or per-deflate-block entry
// (median deflate block is about 17-21 KiB compressed, ~64 KiB uncompressed).
var granularities = []int64{4 << 20, 1 << 20, 256 << 10, 64 << 10}

type fetchCost struct {
	Unit int64 `json:"unit_bytes"`
	// headers carried in the index: a unit is fetched only if it holds
	// payload bytes whose chunk is not already in A.
	HeadersCarriedPct      float64 `json:"headers_carried_fetch_pct_of_today"`
	HeadersCarriedRequests int     `json:"headers_carried_range_requests"`
	// headers fetched from the registry: a unit holding any tar header is
	// fetched too (rebuilds change most headers' mtimes).
	HeadersFetchedPct      float64 `json:"headers_fetched_fetch_pct_of_today"`
	HeadersFetchedRequests int     `json:"headers_fetched_range_requests"`
}

// mark sets every unit that overlaps [off, off+n).
func mark(units []bool, unit, off, n int64) {
	for u := off / unit; u <= (off+n-1)/unit && u < int64(len(units)); u++ {
		units[u] = true
	}
}

// cost returns the uncompressed bytes fetched and the number of range
// requests (adjacent fetched units coalesced into one request).
func cost(units []bool, unit, total int64) (bytes int64, reqs int) {
	for i, need := range units {
		if !need {
			continue
		}
		if i == 0 || !units[i-1] {
			reqs++
		}
		sz := unit
		if end := int64(i+1) * unit; end > total {
			sz = total - int64(i)*unit
		}
		bytes += sz
	}
	return
}

// ---------------------------------------------------------------- images

type layerInfo struct {
	Digest     string `json:"digest"`
	DiffID     string `json:"diff_id"`
	ChainID    string `json:"chain_id"`
	Compressed int64  `json:"compressed_bytes"`
	layer      v1.Layer
}

func loadImage(ref, platform string) ([]layerInfo, error) {
	r, err := name.ParseReference(ref)
	if err != nil {
		return nil, err
	}
	p, err := v1.ParsePlatform(platform)
	if err != nil {
		return nil, err
	}
	img, err := remote.Image(r, remote.WithPlatform(*p), remote.WithAuthFromKeychain(authn.DefaultKeychain))
	if err != nil {
		return nil, err
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return nil, err
	}
	ls, err := img.Layers()
	if err != nil {
		return nil, err
	}
	if len(ls) != len(cfg.RootFS.DiffIDs) {
		return nil, fmt.Errorf("%s: %d layers but %d diff_ids", ref, len(ls), len(cfg.RootFS.DiffIDs))
	}
	var out []layerInfo
	chain := ""
	for i, l := range ls {
		d, err := l.Digest()
		if err != nil {
			return nil, err
		}
		sz, err := l.Size()
		if err != nil {
			return nil, err
		}
		diff := cfg.RootFS.DiffIDs[i].String()
		// chainID as containerd computes it (OCI image spec, "ChainID")
		if chain == "" {
			chain = diff
		} else {
			s := sha256.Sum256([]byte(chain + " " + diff))
			chain = fmt.Sprintf("sha256:%x", s)
		}
		out = append(out, layerInfo{Digest: d.String(), DiffID: diff, ChainID: chain, Compressed: sz, layer: l})
	}
	return out, nil
}

// chunkAll chunks layers concurrently, at most par at a time.
func chunkAll(ref string, ls []layerInfo, par int) ([]*layerStats, error) {
	out := make([]*layerStats, len(ls))
	errs := make([]error, len(ls))
	sem := make(chan struct{}, par)
	var wg sync.WaitGroup
	for i := range ls {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			t := time.Now()
			out[i], errs[i] = chunkLayer(ls[i].layer)
			if errs[i] == nil {
				log.Printf("%s layer %d/%d %s: %d MB compressed, %d MB tar, %s",
					ref, i+1, len(ls), ls[i].Digest[7:19], ls[i].Compressed>>20, out[i].TarBytes>>20, time.Since(t).Round(time.Second))
			}
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			return nil, fmt.Errorf("%s layer %s: %w", ref, ls[i].Digest, err)
		}
	}
	return out, nil
}

// ---------------------------------------------------------------- report

type result struct {
	A        string `json:"image_a"`
	B        string `json:"image_b"`
	Platform string `json:"platform"`

	BLayers          int   `json:"b_layers"`
	BCompressedTotal int64 `json:"b_compressed_bytes"`

	// B layers containerd already shares with A (same chainID): free today.
	ChainIDSharedLayers     int   `json:"chainid_shared_layers"`
	ChainIDSharedCompressed int64 `json:"chainid_shared_compressed_bytes"`

	// Same blob digest as an A layer but a different parent chain, so a new
	// snapshot: soci fetches it again today. Reusable by a layer-digest key.
	SameBlobNewChainLayers     int   `json:"same_blob_new_chain_layers"`
	SameBlobNewChainCompressed int64 `json:"same_blob_new_chain_compressed_bytes"`

	// Everything below is over the B layers that are NOT chainID-shared.
	RestLayers     int   `json:"rest_layers"`
	RestCompressed int64 `json:"rest_compressed_bytes"`
	RestTar        int64 `json:"rest_tar_bytes"`
	RestPayload    int64 `json:"rest_payload_bytes"`
	RestMeta       int64 `json:"rest_meta_bytes"`

	PayloadInA      int64   `json:"payload_bytes_already_in_a"`
	PayloadDupInB   int64   `json:"payload_bytes_duplicate_within_b"`
	PayloadNovel    int64   `json:"payload_bytes_novel"`
	OverlapPctOfTar float64 `json:"overlap_pct_of_rest_tar"`

	// Disk for B's non-shared layers once fully resident on the node.
	// Today: background fetch caches spans compressed, so ~RestCompressed.
	// CAS raw: novel uncompressed chunk bytes plus raw meta bytes.
	// CAS zstd: the same with every chunk and the meta zstd-compressed at rest.
	DiskTodayBytes     int64   `json:"disk_today_bytes"`
	DiskCASBytes       int64   `json:"disk_cas_bytes"`
	DiskCASvsToday     float64 `json:"disk_cas_over_today"`
	DiskCASZstdBytes   int64   `json:"disk_cas_zstd_bytes"`
	DiskCASZstdvsToday float64 `json:"disk_cas_zstd_over_today"`

	// The same, for the whole pair (A plus B's non-shared layers).
	NodeDiskToday      int64   `json:"node_disk_today_bytes"`
	NodeDiskCAS        int64   `json:"node_disk_cas_bytes"`
	NodeCASvsToday     float64 `json:"node_disk_cas_over_today"`
	NodeDiskCASZstd    int64   `json:"node_disk_cas_zstd_bytes"`
	NodeCASZstdvsToday float64 `json:"node_disk_cas_zstd_over_today"`

	// Registry bytes and range requests for B's non-shared layers when A is
	// resident, if a fetch could start and stop at each unit size. Percent
	// is of today's bytes (the whole layers); today's request count is
	// TodayRequests (one per 4 MiB span).
	TodayRequests int         `json:"today_range_requests"`
	Fetch         []fetchCost `json:"fetch"`

	// CPU per GB of uncompressed chunk data, single core.
	CPUSha256SecPerGB  float64 `json:"cpu_sha256_sec_per_gb"`
	CPUZstdEncSecPerGB float64 `json:"cpu_zstd_encode_sec_per_gb"`
	CPUZstdDecSecPerGB float64 `json:"cpu_zstd_decode_sec_per_gb"`
	ZstdRatioAllChunks float64 `json:"zstd_ratio_all_chunks"`

	// The same pair under each chunking policy (see policies).
	Policies []policyResult `json:"policies"`

	Seconds float64 `json:"seconds"`
}

// policyResult is overlap and disk for one chunking policy. zstd disk is an
// estimate: each policy's raw bytes times the zstd ratio measured on the
// default policy's chunks for this pair (the bytes are the same files).
type policyResult struct {
	Name             string  `json:"name"`
	OverlapPctOfTar  float64 `json:"overlap_pct_of_rest_tar"`
	NodeObjects      int     `json:"node_objects"`
	MeanObjectKiB    float64 `json:"mean_object_kib"`
	NodeDiskRawX     float64 `json:"node_disk_raw_over_today"`
	NodeDiskZstdEstX float64 `json:"node_disk_zstd_est_over_today"`
}

// policies picks a layer's objects under each chunking policy. Every policy
// keeps files of 16 KiB to 1 MiB whole; they differ in small and large files.
var policies = []struct {
	name string
	pick func(*layerStats) []chunkRef
}{
	// small files packed with CDC, large files CDC (the fork's design doc)
	{"packed-small+cdc", func(st *layerStats) []chunkRef { return st.chunks }},
	// every small file its own object, large files CDC (semantic-soci-cas)
	{"file-small+cdc", func(st *layerStats) []chunkRef {
		out := append([]chunkRef(nil), st.smallWhole...)
		for _, c := range st.chunks {
			if c.kind != kindPacked {
				out = append(out, c)
			}
		}
		return out
	}},
	// every file one object, no CDC anywhere
	{"whole-file", func(st *layerStats) []chunkRef {
		out := append(append([]chunkRef(nil), st.smallWhole...), st.largeWhole...)
		for _, c := range st.chunks {
			if c.kind == kindWhole {
				out = append(out, c)
			}
		}
		return out
	}},
	// every small file its own object, large files fixed 512 KiB pieces
	{"file-small+fixed512k", func(st *layerStats) []chunkRef {
		out := append(append([]chunkRef(nil), st.smallWhole...), st.largeFixed...)
		for _, c := range st.chunks {
			if c.kind == kindWhole {
				out = append(out, c)
			}
		}
		return out
	}},
}

func evalPolicy(name string, pick func(*layerStats) []chunkRef, sa, sb []*layerStats, r *result, metaRaw, metaZ int64, zratio float64) policyResult {
	inA := map[digestT]bool{}
	var unique int64
	for _, st := range sa {
		for _, c := range pick(st) {
			if !inA[c.d] {
				inA[c.d] = true
				unique += c.size
			}
		}
	}
	seen := map[digestT]bool{}
	var hit int64
	objects := len(inA)
	for _, st := range sb {
		for _, c := range pick(st) {
			switch {
			case inA[c.d]:
				hit += c.size
			case seen[c.d]:
			default:
				seen[c.d] = true
				unique += c.size
				objects++
			}
		}
	}
	return policyResult{
		Name:             name,
		OverlapPctOfTar:  pct(hit, r.RestTar),
		NodeObjects:      objects,
		MeanObjectKiB:    float64(unique) / float64(max(objects, 1)) / 1024,
		NodeDiskRawX:     ratio(unique+metaRaw, r.NodeDiskToday),
		NodeDiskZstdEstX: (float64(unique)/zratio + float64(metaZ)) / float64(max(r.NodeDiskToday, 1)),
	}
}

func pct(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return 100 * float64(a) / float64(b)
}

func ratio(a, b int64) float64 { return float64(a) / float64(max(b, 1)) }

func main() {
	a := flag.String("a", "", "older image (already on the node)")
	b := flag.String("b", "", "newer image (being pulled)")
	platform := flag.String("platform", "linux/amd64", "platform to resolve")
	par := flag.Int("parallel", 4, "layers decompressed at once")
	lat := flag.String("latency", "", "instead of a pair, time range requests of several sizes against this image's largest layer")
	flag.Parse()
	if *lat != "" {
		latency(*lat, *platform)
		return
	}
	if *a == "" || *b == "" {
		fmt.Fprintln(os.Stderr, "usage: chunkoverlap -a IMAGE -b IMAGE [-platform linux/amd64]\n       chunkoverlap -latency IMAGE")
		os.Exit(2)
	}
	start := time.Now()
	la, err := loadImage(*a, *platform)
	if err != nil {
		log.Fatal(err)
	}
	lb, err := loadImage(*b, *platform)
	if err != nil {
		log.Fatal(err)
	}

	r := result{A: *a, B: *b, Platform: *platform, BLayers: len(lb)}
	aChains, aBlobs := map[string]bool{}, map[string]bool{}
	for _, l := range la {
		aChains[l.ChainID] = true
		aBlobs[l.Digest] = true
	}

	// Which B layers need chunking at all.
	var rest []layerInfo
	for _, l := range lb {
		r.BCompressedTotal += l.Compressed
		switch {
		case aChains[l.ChainID]:
			r.ChainIDSharedLayers++
			r.ChainIDSharedCompressed += l.Compressed
		default:
			if aBlobs[l.Digest] {
				r.SameBlobNewChainLayers++
				r.SameBlobNewChainCompressed += l.Compressed
			}
			rest = append(rest, l)
		}
	}
	r.RestLayers = len(rest)

	// Chunk all of A. Every A layer counts, including ones B shares by
	// chainID, since B's other layers may reuse their content.
	sa, err := chunkAll(*a, la, *par)
	if err != nil {
		log.Fatal(err)
	}
	inA := map[digestT]bool{}
	var aUnique, aUniqueZ, aMeta, aMetaZ, aCompressed, allRaw, allZ int64
	for i, st := range sa {
		aMeta += st.MetaBytes
		aMetaZ += st.MetaZstd
		aCompressed += la[i].Compressed
		for _, c := range st.chunks {
			if !inA[c.d] {
				inA[c.d] = true
				aUnique += c.size
				aUniqueZ += c.zsize
			}
		}
	}

	sb, err := chunkAll(*b, rest, *par)
	if err != nil {
		log.Fatal(err)
	}
	seenB := map[digestT]bool{}
	var novelZ, restMetaZ int64
	fetchBytes := make([][2]float64, len(granularities)) // compressed-equivalent bytes, carried / fetched
	fetchReqs := make([][2]int, len(granularities))
	for i, st := range sb {
		r.RestCompressed += rest[i].Compressed
		r.RestTar += st.TarBytes
		r.RestPayload += st.PayloadBytes
		r.RestMeta += st.MetaBytes
		restMetaZ += st.MetaZstd
		r.TodayRequests += int((st.TarBytes + (4 << 20) - 1) / (4 << 20))
		var missing []piece
		for _, c := range st.chunks {
			allRaw += c.size
			allZ += c.zsize
			switch {
			case inA[c.d]:
				r.PayloadInA += c.size
			case seenB[c.d]:
				r.PayloadDupInB += c.size
				missing = append(missing, c.pieces...) // fetched once more, conservatively
			default:
				seenB[c.d] = true
				r.PayloadNovel += c.size
				novelZ += c.zsize
				missing = append(missing, c.pieces...)
			}
		}
		// Compressed bytes are estimated as the layer's compression ratio
		// applied to the uncompressed bytes fetched.
		cratio := float64(rest[i].Compressed) / float64(max(st.TarBytes, 1))
		for gi, g := range granularities {
			n := (st.TarBytes + g - 1) / g
			carried := make([]bool, n)
			for _, p := range missing {
				mark(carried, g, p.uoff, p.n)
			}
			fetched := append([]bool(nil), carried...)
			// meta = everything outside payload runs
			prev := int64(0)
			for _, p := range append(st.payload, piece{st.TarBytes, 0}) {
				if p.uoff > prev {
					mark(fetched, g, prev, p.uoff-prev)
				}
				prev = p.uoff + p.n
			}
			b1, q1 := cost(carried, g, st.TarBytes)
			b2, q2 := cost(fetched, g, st.TarBytes)
			fetchBytes[gi][0] += float64(b1) * cratio
			fetchBytes[gi][1] += float64(b2) * cratio
			fetchReqs[gi][0] += q1
			fetchReqs[gi][1] += q2
		}
	}
	for gi, g := range granularities {
		r.Fetch = append(r.Fetch, fetchCost{
			Unit:                   g,
			HeadersCarriedPct:      100 * fetchBytes[gi][0] / float64(max(r.RestCompressed, 1)),
			HeadersCarriedRequests: fetchReqs[gi][0],
			HeadersFetchedPct:      100 * fetchBytes[gi][1] / float64(max(r.RestCompressed, 1)),
			HeadersFetchedRequests: fetchReqs[gi][1],
		})
	}
	r.OverlapPctOfTar = pct(r.PayloadInA, r.RestTar)
	r.DiskTodayBytes = r.RestCompressed
	r.DiskCASBytes = r.PayloadNovel + r.RestMeta
	r.DiskCASvsToday = ratio(r.DiskCASBytes, r.DiskTodayBytes)
	r.DiskCASZstdBytes = novelZ + restMetaZ
	r.DiskCASZstdvsToday = ratio(r.DiskCASZstdBytes, r.DiskTodayBytes)
	r.NodeDiskToday = aCompressed + r.RestCompressed
	r.NodeDiskCAS = aUnique + aMeta + r.DiskCASBytes
	r.NodeCASvsToday = ratio(r.NodeDiskCAS, r.NodeDiskToday)
	r.NodeDiskCASZstd = aUniqueZ + aMetaZ + r.DiskCASZstdBytes
	r.NodeCASZstdvsToday = ratio(r.NodeDiskCASZstd, r.NodeDiskToday)
	gbf := func(n *atomic.Int64) float64 { return float64(n.Load()) / 1e9 }
	r.CPUSha256SecPerGB = float64(hashNanos.Load()) / 1e9 / gbf(&hashBytes)
	r.CPUZstdEncSecPerGB = float64(zencNanos.Load()) / 1e9 / gbf(&zencBytes)
	r.CPUZstdDecSecPerGB = float64(zdecNanos.Load()) / 1e9 / gbf(&zencBytes)
	r.ZstdRatioAllChunks = ratio(allRaw, allZ)
	for _, p := range policies {
		r.Policies = append(r.Policies, evalPolicy(p.name, p.pick, sa, sb, &r, aMeta+r.RestMeta, aMetaZ+restMetaZ, r.ZstdRatioAllChunks))
	}
	r.Seconds = time.Since(start).Seconds()

	mb := func(n int64) string { return fmt.Sprintf("%.0f MB", float64(n)/1e6) }
	fmt.Fprintf(os.Stderr, "\n%s -> %s\n", *a, *b)
	fmt.Fprintf(os.Stderr, "  B: %d layers, %s compressed; chainID-shared with A: %d layers, %s\n",
		r.BLayers, mb(r.BCompressedTotal), r.ChainIDSharedLayers, mb(r.ChainIDSharedCompressed))
	fmt.Fprintf(os.Stderr, "  not shared: %d layers, %s compressed, %s tar (same blob, new chain: %d layers)\n",
		r.RestLayers, mb(r.RestCompressed), mb(r.RestTar), r.SameBlobNewChainLayers)
	fmt.Fprintf(os.Stderr, "  overlap beyond chainID: %s of %s tar = %.1f%%\n", mb(r.PayloadInA), mb(r.RestTar), r.OverlapPctOfTar)
	fmt.Fprintf(os.Stderr, "  disk for B's new layers: today %s, CAS raw %s (%.2fx), CAS zstd %s (%.2fx)\n",
		mb(r.DiskTodayBytes), mb(r.DiskCASBytes), r.DiskCASvsToday, mb(r.DiskCASZstdBytes), r.DiskCASZstdvsToday)
	fmt.Fprintf(os.Stderr, "  node disk for the pair: today %s, CAS raw %s (%.2fx), CAS zstd %s (%.2fx)\n",
		mb(r.NodeDiskToday), mb(r.NodeDiskCAS), r.NodeCASvsToday, mb(r.NodeDiskCASZstd), r.NodeCASZstdvsToday)
	for _, f := range r.Fetch {
		fmt.Fprintf(os.Stderr, "  fetch at %4d KiB: headers carried %5.1f%% of today in %d reqs; headers fetched %5.1f%% in %d reqs (today %d reqs)\n",
			f.Unit>>10, f.HeadersCarriedPct, f.HeadersCarriedRequests, f.HeadersFetchedPct, f.HeadersFetchedRequests, r.TodayRequests)
	}
	fmt.Fprintf(os.Stderr, "  CPU per GB: sha256 %.2fs, zstd encode %.2fs, decode %.2fs; zstd ratio %.2fx\n",
		r.CPUSha256SecPerGB, r.CPUZstdEncSecPerGB, r.CPUZstdDecSecPerGB, r.ZstdRatioAllChunks)
	for _, p := range r.Policies {
		fmt.Fprintf(os.Stderr, "  policy %-22s overlap %5.1f%%, %7d objects (mean %6.0f KiB), node disk raw %.2fx, zstd est %.2fx\n",
			p.Name, p.OverlapPctOfTar, p.NodeObjects, p.MeanObjectKiB, p.NodeDiskRawX, p.NodeDiskZstdEstX)
	}
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(r); err != nil {
		log.Fatal(err)
	}
}

// ---------------------------------------------------------------- latency

// latency times sequential range GETs of several sizes at random offsets in
// the image's largest layer, against the blob URL the registry redirects to
// (soci keeps using that URL once resolved). It reports the median per size.
func latency(ref, platform string) {
	ls, err := loadImage(ref, platform)
	if err != nil {
		log.Fatal(err)
	}
	big := ls[0]
	for _, l := range ls {
		if l.Compressed > big.Compressed {
			big = l
		}
	}
	r, err := name.ParseReference(ref)
	if err != nil {
		log.Fatal(err)
	}
	repo := r.Context()
	auth, err := authn.DefaultKeychain.Resolve(repo)
	if err != nil {
		log.Fatal(err)
	}
	tr, err := transport.NewWithContext(context.Background(), repo.Registry, auth, http.DefaultTransport, []string{repo.Scope(transport.PullScope)})
	if err != nil {
		log.Fatal(err)
	}
	client := &http.Client{Transport: tr}
	blobURL := fmt.Sprintf("%s://%s/v2/%s/blobs/%s", repo.Scheme(), repo.RegistryStr(), repo.RepositoryStr(), big.Digest)
	get := func(c *http.Client, u string, off, n int64) (time.Duration, string) {
		req, _ := http.NewRequest(http.MethodGet, u, nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+n-1))
		t := time.Now()
		resp, err := c.Do(req)
		if err != nil {
			log.Fatal(err)
		}
		defer resp.Body.Close()
		got, _ := io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != http.StatusPartialContent || got != n {
			log.Fatalf("range GET: status %d, %d of %d bytes", resp.StatusCode, got, n)
		}
		return time.Since(t), resp.Request.URL.String()
	}
	// Resolve the redirect once, as soci does, then hit the final URL directly.
	_, final := get(client, blobURL, 0, 1)
	direct := http.DefaultClient
	if final == blobURL {
		direct = client
	}
	sizes := []int64{64 << 10, 256 << 10, 1 << 20, 4 << 20}
	const tries = 15
	fmt.Fprintf(os.Stderr, "%s largest layer %s, %d MB\n", ref, big.Digest[7:19], big.Compressed>>20)
	type row struct {
		Size     int64   `json:"size_bytes"`
		MedianMs float64 `json:"median_ms"`
		MBps     float64 `json:"mb_per_s"`
	}
	var rows []row
	rnd := uint64(1)
	for _, n := range sizes {
		var ds []time.Duration
		for i := 0; i < tries; i++ {
			rnd = rnd*6364136223846793005 + 1442695040888963407
			off := int64(rnd>>1) % (big.Compressed - n)
			d, _ := get(direct, final, off, n)
			ds = append(ds, d)
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		med := ds[len(ds)/2]
		rows = append(rows, row{n, float64(med.Microseconds()) / 1000, float64(n) / 1e6 / med.Seconds()})
		fmt.Fprintf(os.Stderr, "  %5d KiB: median %6.1f ms (%.0f MB/s)\n", n>>10, float64(med.Microseconds())/1000, float64(n)/1e6/med.Seconds())
	}
	json.NewEncoder(os.Stdout).Encode(map[string]any{"image": ref, "layer": big.Digest, "rows": rows})
}
