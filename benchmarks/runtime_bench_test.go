package benchmarks

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"testing"
	"time"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/internal/testutil"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
	scasruntime "github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/runtime"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/store"
)

type benchIndex []index.Entry

func (f benchIndex) Lookup(start, end uint64) []index.Entry {
	return f.LookupInto(nil, start, end)
}

func (f benchIndex) LookupInto(dst []index.Entry, start, end uint64) []index.Entry {
	dst = dst[:0]
	for _, e := range f {
		if e.End() > start && e.AbsoluteOffset < end {
			dst = append(dst, e)
		}
	}
	sort.Slice(dst, func(i, j int) bool { return dst[i].AbsoluteOffset < dst[j].AbsoluteOffset })
	return dst
}

func BenchmarkWarmRead4KiB(b *testing.B) {
	for _, maxFDs := range []int{0, 256} {
		name := "open-per-read"
		if maxFDs > 0 {
			name = "descriptor-cache"
		}
		b.Run(name, func(b *testing.B) {
			data := testutil.RandomBytes(1<<20, 81)
			dg := digest.Sum(data)
			cache, err := store.Open(store.Config{Root: b.TempDir(), MaxOpenFiles: maxFDs})
			if err != nil {
				b.Fatal(err)
			}
			defer cache.Close()
			if err := cache.Put(context.Background(), "bench", dg, bytes.NewReader(data), int64(len(data))); err != nil {
				b.Fatal(err)
			}
			idx := benchIndex{{AbsoluteOffset: 0, Length: uint32(len(data)), Digest: dg}}
			overlay, err := scasruntime.New(scasruntime.Config{Index: idx, Store: cache, Namespace: "bench", Backing: bytes.NewReader(data)})
			if err != nil {
				b.Fatal(err)
			}
			buf := make([]byte, 4096)
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := overlay.ReadAt(buf, 4096); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkColdReadCoalescing8MiB(b *testing.B) {
	data := testutil.RandomBytes(8<<20, 82)
	entries := make(benchIndex, 0, 16)
	for start := 0; start < len(data); start += 512 << 10 {
		end := start + (512 << 10)
		entries = append(entries, index.Entry{AbsoluteOffset: uint64(start), Length: uint32(end - start), Digest: digest.Sum(data[start:end])})
	}
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		backing := &testutil.CountingReaderAt{Data: data}
		cache, err := store.Open(store.Config{Root: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		overlay, err := scasruntime.New(scasruntime.Config{Index: entries, Store: cache, Namespace: "bench", Backing: backing})
		if err != nil {
			b.Fatal(err)
		}
		buf := make([]byte, len(data))
		if _, err := overlay.ReadAt(buf, 0); err != nil {
			b.Fatal(err)
		}
		if backing.Reads != 1 {
			b.Fatalf("backing reads=%d, want 1", backing.Reads)
		}
	}
}

func BenchmarkPublication1MiB(b *testing.B) {
	data := testutil.RandomBytes(1<<20, 83)
	dg := digest.Sum(data)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()

	b.Run("synchronous", func(b *testing.B) {
		cache, err := store.Open(store.Config{Root: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		defer cache.Close()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ns := fmt.Sprintf("sync-%d", i)
			if err := cache.Put(context.Background(), ns, dg, bytes.NewReader(data), int64(len(data))); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("async-submit", func(b *testing.B) {
		cache, err := store.Open(store.Config{Root: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		defer cache.Close()
		publisher := scasruntime.NewPublisher(cache, scasruntime.PublisherConfig{Workers: 2, QueueDepth: max(16, b.N+1), MaxQueuedBytes: int64(max(16, b.N+1)) << 20})
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ns := fmt.Sprintf("async-%d", i)
			if !publisher.Submit(ns, dg, data) {
				b.Fatal("submission dropped")
			}
		}
		b.StopTimer()
		if err := publisher.Close(); err != nil {
			b.Fatal(err)
		}
	})
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func BenchmarkWarmSequential8MiBByChunkSize(b *testing.B) {
	data := testutil.RandomBytes(8<<20, 84)
	for _, chunkSize := range []int{256 << 10, 512 << 10, 1 << 20} {
		b.Run(fmt.Sprintf("chunk-%dk", chunkSize>>10), func(b *testing.B) {
			cache, err := store.Open(store.Config{Root: b.TempDir(), MaxOpenFiles: 256})
			if err != nil {
				b.Fatal(err)
			}
			defer cache.Close()
			entries := make(benchIndex, 0, len(data)/chunkSize)
			for start := 0; start < len(data); start += chunkSize {
				end := start + chunkSize
				dg := digest.Sum(data[start:end])
				if err := cache.Put(context.Background(), "bench", dg, bytes.NewReader(data[start:end]), int64(end-start)); err != nil {
					b.Fatal(err)
				}
				entries = append(entries, index.Entry{AbsoluteOffset: uint64(start), Length: uint32(end - start), Digest: dg})
			}
			overlay, err := scasruntime.New(scasruntime.Config{Index: entries, Store: cache, Namespace: "bench", Backing: bytes.NewReader(data)})
			if err != nil {
				b.Fatal(err)
			}
			buf := make([]byte, len(data))
			// Prime descriptor cache outside the timed region.
			if _, err := overlay.ReadAt(buf, 0); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := overlay.ReadAt(buf, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type latencyReaderAt struct {
	data  []byte
	delay time.Duration
	reads int
}

func (r *latencyReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.reads++
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	n := copy(p, r.data[off:])
	if n != len(p) {
		return n, io.EOF
	}
	return n, nil
}

func BenchmarkColdMissReadCoalescingComparison(b *testing.B) {
	data := testutil.RandomBytes(8<<20, 85)
	const chunkSize = 512 << 10
	entries := make(benchIndex, 0, len(data)/chunkSize)
	for start := 0; start < len(data); start += chunkSize {
		end := start + chunkSize
		entries = append(entries, index.Entry{AbsoluteOffset: uint64(start), Length: uint32(end - start), Digest: digest.Sum(data[start:end])})
	}
	for _, delay := range []time.Duration{0, 100 * time.Microsecond} {
		label := "memory"
		if delay > 0 {
			label = "100us-per-read"
		}
		b.Run(label+"/legacy-16-reads", func(b *testing.B) {
			buf := make([]byte, len(data))
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				backing := &latencyReaderAt{data: data, delay: delay}
				for _, e := range entries {
					start := int(e.AbsoluteOffset)
					if _, err := backing.ReadAt(buf[start:start+int(e.Length)], int64(e.AbsoluteOffset)); err != nil {
						b.Fatal(err)
					}
				}
				if backing.reads != len(entries) {
					b.Fatalf("reads=%d", backing.reads)
				}
			}
		})
		b.Run(label+"/coalesced-1-read", func(b *testing.B) {
			cache, err := store.Open(store.Config{Root: b.TempDir()})
			if err != nil {
				b.Fatal(err)
			}
			defer cache.Close()
			buf := make([]byte, len(data))
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				backing := &latencyReaderAt{data: data, delay: delay}
				overlay, err := scasruntime.New(scasruntime.Config{Index: entries, Store: cache, Namespace: "bench", Backing: backing})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := overlay.ReadAt(buf, 0); err != nil {
					b.Fatal(err)
				}
				if backing.reads != 1 {
					b.Fatalf("reads=%d", backing.reads)
				}
			}
		})
	}
}
