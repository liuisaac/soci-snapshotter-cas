// scas-read is a deterministic integration harness. Its backing file must be
// the uncompressed tar stream; production SOCI supplies an equivalent ReaderAt
// through its span manager.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
	scasruntime "github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/runtime"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/store"
)

func main() {
	indexPath := flag.String("index", "", "semantic CAS index path")
	backingPath := flag.String("backing", "", "uncompressed tar backing file")
	cacheRoot := flag.String("cache", "", "cache root")
	namespace := flag.String("namespace", "local-demo", "trust-domain namespace")
	offset := flag.Int64("offset", 0, "absolute uncompressed offset")
	length := flag.Int("length", 0, "number of bytes")
	output := flag.String("output", "-", "output path or - for stdout")
	flag.Parse()
	if *indexPath == "" || *backingPath == "" || *cacheRoot == "" || *length < 0 {
		fmt.Fprintln(os.Stderr, "scas-read: -index, -backing, -cache, and nonnegative -length are required")
		os.Exit(2)
	}
	idx, err := index.Open(*indexPath)
	if err != nil {
		fatal(err)
	}
	defer idx.Close()
	backing, err := os.Open(*backingPath)
	if err != nil {
		fatal(err)
	}
	defer backing.Close()
	cache, err := store.Open(store.Config{Root: *cacheRoot, MaxBytes: 20 << 30, VerifyOnOpen: true, MaxOpenFiles: 256})
	if err != nil {
		fatal(err)
	}
	defer cache.Close()
	overlay, err := scasruntime.New(scasruntime.Config{Index: idx, Store: cache, Namespace: *namespace, Backing: backing, PopulateFullReads: true})
	if err != nil {
		fatal(err)
	}
	buf := make([]byte, *length)
	if _, err := overlay.ReadAt(buf, *offset); err != nil && err != io.EOF {
		fatal(err)
	}
	if *output == "-" {
		if _, err := os.Stdout.Write(buf); err != nil {
			fatal(err)
		}
	} else if err := os.WriteFile(*output, buf, 0o644); err != nil {
		fatal(err)
	}
	fmt.Fprintf(os.Stderr, "scas-read metrics: %+v\n", overlay.Snapshot())
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "scas-read:", err)
	os.Exit(1)
}
