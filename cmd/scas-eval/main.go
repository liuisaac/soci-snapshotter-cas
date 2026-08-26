// scas-eval compares semantic chunkers on two related OCI layer tar streams.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/chunker"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/layer"
)

type result struct {
	Algorithm             string        `json:"algorithm"`
	BaseBuild             time.Duration `json:"base_build"`
	CandidateBuild        time.Duration `json:"candidate_build"`
	BaseEntries           int           `json:"base_entries"`
	CandidateEntries      int           `json:"candidate_entries"`
	CandidateIndexedBytes uint64        `json:"candidate_indexed_bytes"`
	ReusableBytes         uint64        `json:"reusable_bytes"`
	ReusableFraction      float64       `json:"reusable_fraction"`
	CandidateAverageChunk float64       `json:"candidate_average_chunk_bytes"`
	CandidateGearRescues  int64         `json:"candidate_gear_rescues"`
	CandidateForcedCuts   int64         `json:"candidate_forced_cuts"`
}

func main() {
	base := flag.String("base", "", "base layer tar or tar.gz")
	candidate := flag.String("candidate", "", "related candidate layer tar or tar.gz")
	compression := flag.String("compression", "auto", "auto, gzip, or none")
	algorithms := flag.String("algorithms", "nseq-1m,fastcdc,fixed", "comma-separated algorithm names")
	tiny := flag.Int64("tiny-threshold", 4*chunker.KiB, "tiny-file exclusion threshold")
	includeTiny := flag.Bool("include-tiny", false, "include tiny regular files")
	whole := flag.Int64("whole-file-max", chunker.MiB, "whole-file object maximum")
	minSize := flag.Int("min", 0, "chunk minimum in bytes; zero uses the profile default")
	targetSize := flag.Int("target", 0, "chunk target in bytes; zero uses the profile default")
	rescueSize := flag.Int("rescue", 0, "NSeq rescue threshold in bytes; zero uses the profile default")
	maxSize := flag.Int("max", 0, "chunk maximum in bytes; zero uses the profile default")
	flag.Parse()
	if *base == "" || *candidate == "" {
		fmt.Fprintln(os.Stderr, "scas-eval: -base and -candidate are required")
		os.Exit(2)
	}
	var results []result
	for _, name := range strings.Split(*algorithms, ",") {
		algo, err := chunker.ParseAlgorithm(name)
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
		baseManifest, _, baseTime, err := buildPath(*base, layer.Compression(*compression), cfg, *tiny, *includeTiny, *whole)
		if err != nil {
			fatal(err)
		}
		candidateManifest, candidateStats, candidateTime, err := buildPath(*candidate, layer.Compression(*compression), cfg, *tiny, *includeTiny, *whole)
		if err != nil {
			fatal(err)
		}
		reused := reusableBytes(baseManifest, candidateManifest)
		fraction := 0.0
		if candidateManifest.IndexedBytes > 0 {
			fraction = float64(reused) / float64(candidateManifest.IndexedBytes)
		}
		results = append(results, result{
			Algorithm: string(algo), BaseBuild: baseTime, CandidateBuild: candidateTime,
			BaseEntries: len(baseManifest.Entries), CandidateEntries: len(candidateManifest.Entries),
			CandidateIndexedBytes: candidateManifest.IndexedBytes, ReusableBytes: reused,
			ReusableFraction: fraction, CandidateAverageChunk: candidateStats.Chunking.Average(),
			CandidateGearRescues: candidateStats.Chunking.GearCuts, CandidateForcedCuts: candidateStats.Chunking.ForcedCuts,
		})
	}
	b, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		fatal(err)
	}
	fmt.Println(string(b))
}

func buildPath(path string, compression layer.Compression, cfg chunker.Config, tiny int64, includeTiny bool, whole int64) (*index.Manifest, layer.Stats, time.Duration, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, layer.Stats{}, 0, err
	}
	defer f.Close()
	r, closeFn, err := layer.OpenTarStream(f, compression)
	if err != nil {
		return nil, layer.Stats{}, 0, err
	}
	defer closeFn()
	start := time.Now()
	m, stats, err := layer.Build(r, layer.Options{Chunker: cfg, TinyThreshold: tiny, IncludeTiny: includeTiny, WholeFileMax: whole})
	if err == nil {
		_, _ = io.Copy(io.Discard, r)
	}
	return m, stats, time.Since(start), err
}

func reusableBytes(base, candidate *index.Manifest) uint64 {
	resident := make(map[digest.Digest]uint32, len(base.Entries))
	for _, e := range base.Entries {
		resident[e.Digest] = e.Length
	}
	var reused uint64
	for _, e := range candidate.Entries {
		if length, ok := resident[e.Digest]; ok && length == e.Length {
			reused += uint64(e.Length)
		}
	}
	return reused
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "scas-eval:", err)
	os.Exit(1)
}
