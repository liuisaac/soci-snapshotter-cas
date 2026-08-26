package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/chunker"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/layer"
)

type outputStats struct {
	Input            string        `json:"input"`
	Output           string        `json:"output"`
	Algorithm        string        `json:"algorithm"`
	MinimumChunk     int           `json:"minimum_chunk_bytes"`
	TargetChunk      int           `json:"target_chunk_bytes"`
	MaximumChunk     int           `json:"maximum_chunk_bytes"`
	WholeFileMax     int64         `json:"whole_file_max_bytes"`
	LayerDigest      string        `json:"layer_digest"`
	ZTOCDigest       string        `json:"ztoc_digest,omitempty"`
	Elapsed          time.Duration `json:"elapsed"`
	TarBytes         uint64        `json:"uncompressed_tar_bytes"`
	IndexedBytes     uint64        `json:"indexed_payload_bytes"`
	Files            uint64        `json:"regular_files"`
	WholeFiles       uint64        `json:"whole_files"`
	ChunkedFiles     uint64        `json:"chunked_files"`
	SkippedTiny      uint64        `json:"skipped_tiny_files"`
	SkippedTinyBytes uint64        `json:"skipped_tiny_bytes"`
	Entries          uint64        `json:"entries"`
	AverageChunk     float64       `json:"average_chunk_bytes"`
	SequenceCuts     int64         `json:"sequence_cuts"`
	GearCuts         int64         `json:"gear_rescue_cuts"`
	ForcedCuts       int64         `json:"forced_maximum_cuts"`
}

func main() {
	var (
		input         = flag.String("input", "-", "gzip-compressed or plain tar layer; - reads stdin")
		output        = flag.String("output", "", "output .scasidx path (required)")
		compression   = flag.String("compression", "auto", "auto, gzip, or none")
		algorithm     = flag.String("algorithm", string(chunker.AlgorithmFastCDC), "fastcdc, nseq-1m, or fixed")
		minSize       = flag.Int("min", 0, "minimum CDC chunk bytes; zero uses the tuned algorithm profile")
		targetSize    = flag.Int("target", 0, "target chunk bytes; zero uses the tuned algorithm profile")
		rescueSize    = flag.Int("rescue", 0, "NSeq Gear-rescue start bytes; zero uses the tuned profile")
		maxSize       = flag.Int("max", 0, "maximum chunk bytes; zero uses the tuned algorithm profile")
		tiny          = flag.Int64("tiny-threshold", 4*chunker.KiB, "skip files smaller than this; 0 disables threshold")
		includeTiny   = flag.Bool("include-tiny", false, "index tiny files instead of leaving sparse gaps")
		whole         = flag.Int64("whole-file-max", chunker.MiB, "files at or below this size become one object")
		expectedLayer = flag.String("expected-layer-digest", "", "optional expected sha256 of the compressed input")
		ztocString    = flag.String("ztoc-digest", "", "optional sha256 of the associated zTOC")
		statsPath     = flag.String("stats-json", "", "optional path for machine-readable build statistics")
	)
	flag.Parse()

	if *output == "" {
		fatal(errors.New("-output is required"))
	}
	algo, err := chunker.ParseAlgorithm(*algorithm)
	if err != nil {
		fatal(err)
	}
	cfg := chunker.ConfigForAlgorithm(algo)
	if *minSize > 0 {
		cfg.Min = *minSize
	}
	if *targetSize > 0 {
		cfg.Target = *targetSize
	}
	if *rescueSize > 0 {
		cfg.Rescue = *rescueSize
	}
	if *maxSize > 0 {
		cfg.Max = *maxSize
	}
	if *rescueSize == 0 && *targetSize > 0 {
		cfg.Rescue = min(cfg.Max, cfg.Target*2)
	}
	if err := cfg.Validate(); err != nil {
		fatal(err)
	}

	in, closeInput, err := openInput(*input)
	if err != nil {
		fatal(err)
	}
	defer closeInput()

	compressedHash := sha256.New()
	tarStream, closeTar, err := layer.OpenTarStream(io.TeeReader(in, compressedHash), layer.Compression(*compression))
	if err != nil {
		fatal(err)
	}
	start := time.Now()
	manifest, stats, err := layer.Build(tarStream, layer.Options{
		Chunker: cfg, TinyThreshold: *tiny, IncludeTiny: *includeTiny, WholeFileMax: *whole,
	})
	if err != nil {
		_ = closeTar()
		fatal(err)
	}
	// Drain trailing tar/gzip bytes so the compressed-layer digest covers the
	// complete source blob rather than only bytes needed by archive/tar.
	if _, err := io.Copy(io.Discard, tarStream); err != nil {
		_ = closeTar()
		fatal(err)
	}
	if err := closeTar(); err != nil {
		fatal(err)
	}
	copy(manifest.LayerDigest[:], compressedHash.Sum(nil))
	if *ztocString != "" {
		manifest.ZTOCDigest, err = digest.Parse(*ztocString)
		if err != nil {
			fatal(err)
		}
	}
	if *expectedLayer != "" {
		expected, parseErr := digest.Parse(*expectedLayer)
		if parseErr != nil {
			fatal(parseErr)
		}
		if expected != manifest.LayerDigest {
			fatal(fmt.Errorf("compressed layer digest mismatch: expected %s, got %s", expected, manifest.LayerDigest))
		}
	}
	if err := index.WriteFile(*output, manifest); err != nil {
		fatal(err)
	}
	// Shipping gate for the artifact itself: reopen and verify checksum/layout.
	opened, err := index.Open(*output)
	if err != nil {
		fatal(fmt.Errorf("verify written index: %w", err))
	}
	_ = opened.Close()

	result := outputStats{
		Input: *input, Output: *output, Algorithm: string(algo),
		MinimumChunk: cfg.Min, TargetChunk: cfg.Target, MaximumChunk: cfg.Max, WholeFileMax: *whole,
		LayerDigest: manifest.LayerDigest.String(),
		Elapsed:     time.Since(start), TarBytes: stats.TarBytes, IndexedBytes: stats.IndexedBytes,
		Files: stats.RegularFiles, WholeFiles: stats.WholeFiles, ChunkedFiles: stats.ChunkedFiles,
		SkippedTiny: stats.SkippedTiny, SkippedTinyBytes: stats.SkippedTinyBytes, Entries: stats.Entries,
		AverageChunk: stats.Chunking.Average(), SequenceCuts: stats.Chunking.SequenceCuts,
		GearCuts: stats.Chunking.GearCuts, ForcedCuts: stats.Chunking.ForcedCuts,
	}
	if !manifest.ZTOCDigest.IsZero() {
		result.ZTOCDigest = manifest.ZTOCDigest.String()
	}
	encoded, _ := json.MarshalIndent(result, "", "  ")
	fmt.Println(string(encoded))
	if *statsPath != "" {
		if err := os.MkdirAll(filepath.Dir(*statsPath), 0o755); err != nil {
			fatal(err)
		}
		if err := os.WriteFile(*statsPath, append(encoded, '\n'), 0o644); err != nil {
			fatal(err)
		}
	}
}

func openInput(path string) (io.Reader, func() error, error) {
	if path == "-" {
		return os.Stdin, func() error { return nil }, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	return f, f.Close, nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "scas-index:", err)
	os.Exit(1)
}
