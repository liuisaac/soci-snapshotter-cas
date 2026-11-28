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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

const (
	smallFileMax = 16 << 10
	wholeFileMax = 1 << 20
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

// stream feeds bytes through a cdc and emits finished chunks.
type stream struct {
	c    cdc
	buf  []byte
	emit func([]byte)
}

func (s *stream) write(p []byte) {
	s.buf = append(s.buf, p...)
	for len(s.buf) >= s.c.max {
		n := s.c.cut(s.buf, false)
		s.emit(s.buf[:n])
		s.buf = append(s.buf[:0], s.buf[n:]...)
	}
}

func (s *stream) flush() {
	for len(s.buf) > 0 {
		n := s.c.cut(s.buf, true)
		s.emit(s.buf[:n])
		s.buf = append(s.buf[:0], s.buf[n:]...)
	}
}

// ---------------------------------------------------------------- layers

type digestT = [32]byte

// layerStats is what one decompressed layer contributes.
type layerStats struct {
	TarBytes     int64 // uncompressed tar stream length
	PayloadBytes int64 // regular-file payload bytes (the chunked domain)
	MetaBytes    int64 // TarBytes - PayloadBytes
	Files        int64
	chunks       []chunkRef // in order, with duplicates
}

type chunkRef struct {
	d    digestT
	size int64
}

// countingReader tracks how many tar bytes were consumed.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func chunkLayer(l v1.Layer) (*layerStats, error) {
	rc, err := l.Uncompressed()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	cr := &countingReader{r: rc}
	st := &layerStats{}
	emit := func(b []byte) {
		st.chunks = append(st.chunks, chunkRef{d: sha256.Sum256(b), size: int64(len(b))})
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
		st.Files++
		st.PayloadBytes += h.Size
		switch {
		case h.Size < smallFileMax:
			b, err := io.ReadAll(tr)
			if err != nil {
				return nil, err
			}
			small.write(b)
		case h.Size <= wholeFileMax:
			b, err := io.ReadAll(tr)
			if err != nil {
				return nil, err
			}
			emit(b)
		default:
			large := &stream{c: largeCDC, emit: emit}
			for {
				n, err := tr.Read(buf)
				large.write(buf[:n])
				if err == io.EOF {
					break
				}
				if err != nil {
					return nil, err
				}
			}
			large.flush()
		}
	}
	small.flush()
	// drain the trailer and any padding so TarBytes is the full stream
	if _, err := io.Copy(io.Discard, cr); err != nil {
		return nil, err
	}
	st.TarBytes = cr.n
	st.MetaBytes = st.TarBytes - st.PayloadBytes
	return st, nil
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
	// CAS: novel uncompressed chunk bytes plus the meta bytes carried with
	// the index (raw; the design gzips them in the artifact but mmaps raw).
	DiskTodayBytes int64   `json:"disk_today_bytes"`
	DiskCASBytes   int64   `json:"disk_cas_bytes"`
	DiskCASvsToday float64 `json:"disk_cas_over_today"`

	// The same, for the whole pair (A plus B's non-shared layers).
	NodeDiskToday  int64   `json:"node_disk_today_bytes"`
	NodeDiskCAS    int64   `json:"node_disk_cas_bytes"`
	NodeCASvsToday float64 `json:"node_disk_cas_over_today"`

	Seconds float64 `json:"seconds"`
}

func pct(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return 100 * float64(a) / float64(b)
}

func main() {
	a := flag.String("a", "", "older image (already on the node)")
	b := flag.String("b", "", "newer image (being pulled)")
	platform := flag.String("platform", "linux/amd64", "platform to resolve")
	par := flag.Int("parallel", 4, "layers decompressed at once")
	flag.Parse()
	if *a == "" || *b == "" {
		fmt.Fprintln(os.Stderr, "usage: chunkoverlap -a IMAGE -b IMAGE [-platform linux/amd64]")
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
	var aUnique, aMeta, aCompressed int64
	for i, st := range sa {
		aMeta += st.MetaBytes
		aCompressed += la[i].Compressed
		for _, c := range st.chunks {
			if !inA[c.d] {
				inA[c.d] = true
				aUnique += c.size
			}
		}
	}

	sb, err := chunkAll(*b, rest, *par)
	if err != nil {
		log.Fatal(err)
	}
	seenB := map[digestT]bool{}
	for i, st := range sb {
		r.RestCompressed += rest[i].Compressed
		r.RestTar += st.TarBytes
		r.RestPayload += st.PayloadBytes
		r.RestMeta += st.MetaBytes
		for _, c := range st.chunks {
			switch {
			case inA[c.d]:
				r.PayloadInA += c.size
			case seenB[c.d]:
				r.PayloadDupInB += c.size
			default:
				seenB[c.d] = true
				r.PayloadNovel += c.size
			}
		}
	}
	r.OverlapPctOfTar = pct(r.PayloadInA, r.RestTar)
	r.DiskTodayBytes = r.RestCompressed
	r.DiskCASBytes = r.PayloadNovel + r.RestMeta
	r.DiskCASvsToday = float64(r.DiskCASBytes) / float64(max(r.DiskTodayBytes, 1))
	r.NodeDiskToday = aCompressed + r.RestCompressed
	r.NodeDiskCAS = aUnique + aMeta + r.DiskCASBytes
	r.NodeCASvsToday = float64(r.NodeDiskCAS) / float64(max(r.NodeDiskToday, 1))
	r.Seconds = time.Since(start).Seconds()

	mb := func(n int64) string { return fmt.Sprintf("%.0f MB", float64(n)/1e6) }
	fmt.Fprintf(os.Stderr, "\n%s -> %s\n", *a, *b)
	fmt.Fprintf(os.Stderr, "  B: %d layers, %s compressed; chainID-shared with A: %d layers, %s\n",
		r.BLayers, mb(r.BCompressedTotal), r.ChainIDSharedLayers, mb(r.ChainIDSharedCompressed))
	fmt.Fprintf(os.Stderr, "  not shared: %d layers, %s compressed, %s tar (same blob, new chain: %d layers)\n",
		r.RestLayers, mb(r.RestCompressed), mb(r.RestTar), r.SameBlobNewChainLayers)
	fmt.Fprintf(os.Stderr, "  overlap beyond chainID: %s of %s tar = %.1f%%\n", mb(r.PayloadInA), mb(r.RestTar), r.OverlapPctOfTar)
	fmt.Fprintf(os.Stderr, "  disk for B's new layers: today %s, CAS %s (%.2fx)\n", mb(r.DiskTodayBytes), mb(r.DiskCASBytes), r.DiskCASvsToday)
	fmt.Fprintf(os.Stderr, "  node disk for the pair: today %s, CAS %s (%.2fx)\n", mb(r.NodeDiskToday), mb(r.NodeDiskCAS), r.NodeCASvsToday)
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(r); err != nil {
		log.Fatal(err)
	}
}
