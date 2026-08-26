// scas-fixture creates two deterministic, related OCI layer tar streams for
// algorithm and end-to-end validation. The candidate reorders stable files,
// changes metadata, and inserts one byte into a large payload.
package main

import (
	"archive/tar"
	"compress/gzip"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/chunker"
)

type fileSpec struct {
	name    string
	data    []byte
	mode    int64
	modTime time.Time
}

func main() {
	outDir := flag.String("output-dir", "validation-fixtures", "directory for generated layers")
	stableMiB := flag.Int("stable-mib", 16, "unchanged large-file size in MiB")
	changedMiB := flag.Int("changed-mib", 32, "edited large-file size in MiB before insertion")
	insertAt := flag.Int64("insert-at", 3*chunker.MiB, "byte offset of the candidate insertion")
	seed := flag.Int64("seed", 20260824, "deterministic pseudorandom seed")
	gzipOutput := flag.Bool("gzip", false, "write .tar.gz rather than plain .tar")
	flag.Parse()

	if *stableMiB <= 0 || *changedMiB <= 0 {
		fatal(fmt.Errorf("file sizes must be positive"))
	}
	stableSize := int64(*stableMiB) * chunker.MiB
	changedSize := int64(*changedMiB) * chunker.MiB
	if *insertAt < 0 || *insertAt > changedSize {
		fatal(fmt.Errorf("insert offset %d outside changed file of %d bytes", *insertAt, changedSize))
	}
	if stableSize > int64(maxInt()) || changedSize > int64(maxInt()) {
		fatal(fmt.Errorf("fixture sizes exceed platform limits"))
	}

	rng := rand.New(rand.NewSource(*seed))
	stable := make([]byte, int(stableSize))
	changed := make([]byte, int(changedSize))
	if _, err := io.ReadFull(rng, stable); err != nil {
		fatal(err)
	}
	if _, err := io.ReadFull(rng, changed); err != nil {
		fatal(err)
	}
	candidateChanged := make([]byte, 0, len(changed)+1)
	candidateChanged = append(candidateChanged, changed[:int(*insertAt)]...)
	candidateChanged = append(candidateChanged, 0x42)
	candidateChanged = append(candidateChanged, changed[int(*insertAt):]...)

	small := make([]byte, 512*chunker.KiB)
	if _, err := io.ReadFull(rng, small); err != nil {
		fatal(err)
	}
	baseTime := time.Unix(1_700_000_000, 0).UTC()
	candidateTime := baseTime.Add(24 * time.Hour)

	base := []fileSpec{
		{name: "usr/lib/stable.bin", data: stable, mode: 0o644, modTime: baseTime},
		{name: "opt/app/changed.bin", data: changed, mode: 0o755, modTime: baseTime},
		{name: "etc/unchanged-small.dat", data: small, mode: 0o640, modTime: baseTime},
	}
	candidate := []fileSpec{
		{name: "opt/app/changed.bin", data: candidateChanged, mode: 0o755, modTime: candidateTime},
		{name: "etc/unchanged-small.dat", data: small, mode: 0o600, modTime: candidateTime},
		{name: "usr/lib/stable.bin", data: stable, mode: 0o444, modTime: candidateTime},
		{name: "etc/new-tiny.conf", data: []byte("feature=true\n"), mode: 0o644, modTime: candidateTime},
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		fatal(err)
	}
	ext := ".tar"
	if *gzipOutput {
		ext += ".gz"
	}
	basePath := filepath.Join(*outDir, "base"+ext)
	candidatePath := filepath.Join(*outDir, "candidate"+ext)
	if err := writeLayer(basePath, base, *gzipOutput); err != nil {
		fatal(err)
	}
	if err := writeLayer(candidatePath, candidate, *gzipOutput); err != nil {
		fatal(err)
	}
	fmt.Printf("base=%s\ncandidate=%s\n", basePath, candidatePath)
}

func writeLayer(path string, files []fileSpec, compressed bool) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(path)
		}
	}()

	var output io.Writer = f
	var zw *gzip.Writer
	if compressed {
		zw, err = gzip.NewWriterLevel(f, gzip.BestSpeed)
		if err != nil {
			_ = f.Close()
			return err
		}
		output = zw
	}
	tw := tar.NewWriter(output)
	for _, spec := range files {
		hdr := &tar.Header{
			Name:     spec.name,
			Mode:     spec.mode,
			Size:     int64(len(spec.data)),
			Typeflag: tar.TypeReg,
			ModTime:  spec.modTime,
			Format:   tar.FormatPAX,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			_ = tw.Close()
			if zw != nil {
				_ = zw.Close()
			}
			_ = f.Close()
			return err
		}
		if _, err := tw.Write(spec.data); err != nil {
			_ = tw.Close()
			if zw != nil {
				_ = zw.Close()
			}
			_ = f.Close()
			return err
		}
	}
	if err := tw.Close(); err != nil {
		if zw != nil {
			_ = zw.Close()
		}
		_ = f.Close()
		return err
	}
	if zw != nil {
		if err := zw.Close(); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	ok = true
	return nil
}

func maxInt() int { return int(^uint(0) >> 1) }

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "scas-fixture:", err)
	os.Exit(1)
}
