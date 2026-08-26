package benchmarks

import (
	"bytes"
	"testing"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/internal/testutil"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/chunker"
)

var benchmarkData = testutil.RandomBytes(32*chunker.MiB, 2026)

func BenchmarkChunkers(b *testing.B) {
	for _, algorithm := range []chunker.Algorithm{chunker.AlgorithmNSeq, chunker.AlgorithmFastCDC, chunker.AlgorithmFixed} {
		b.Run(string(algorithm), func(b *testing.B) {
			cfg := chunker.DefaultConfig()
			cfg.Algorithm = algorithm
			b.SetBytes(int64(len(benchmarkData)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := chunker.Process(bytes.NewReader(benchmarkData), int64(len(benchmarkData)), cfg, nil)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
