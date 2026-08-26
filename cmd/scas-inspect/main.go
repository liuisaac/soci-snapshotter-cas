package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
)

type summary struct {
	Path         string      `json:"path"`
	MediaType    string      `json:"media_type"`
	Version      uint32      `json:"version"`
	LayerDigest  string      `json:"layer_digest"`
	ZTOCDigest   string      `json:"ztoc_digest"`
	IndexedBytes uint64      `json:"indexed_bytes"`
	EntryCount   int         `json:"entry_count"`
	FileCount    int         `json:"file_count"`
	Files        []fileJSON  `json:"files,omitempty"`
	Entries      []entryJSON `json:"entries,omitempty"`
}

type fileJSON struct {
	ID            int    `json:"id"`
	Path          string `json:"path"`
	PayloadOffset uint64 `json:"payload_offset"`
	PayloadSize   uint64 `json:"payload_size"`
	FirstEntry    uint64 `json:"first_entry"`
	EntryCount    uint32 `json:"entry_count"`
	Mode          string `json:"mode"`
	Flags         uint32 `json:"flags"`
}

type entryJSON struct {
	ID             int    `json:"id"`
	AbsoluteOffset uint64 `json:"absolute_offset"`
	FileOffset     uint64 `json:"file_offset"`
	Length         uint32 `json:"length"`
	FileID         uint32 `json:"file_id"`
	Digest         string `json:"sha256"`
	Flags          uint32 `json:"flags"`
}

func main() {
	showFiles := flag.Bool("files", true, "include file records")
	showEntries := flag.Bool("entries", false, "include every chunk entry")
	pretty := flag.Bool("pretty", true, "pretty-print JSON")
	flag.Parse()
	if flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: scas-inspect [flags] <index.scasidx>")
		os.Exit(2)
	}
	path := flag.Arg(0)
	idx, err := index.Open(path)
	if err != nil {
		fatal(err)
	}
	defer idx.Close()
	out := summary{
		Path: path, MediaType: index.MediaType, Version: index.Version,
		LayerDigest: idx.LayerDigest().String(), ZTOCDigest: idx.ZTOCDigest().String(),
		IndexedBytes: idx.IndexedBytes(), EntryCount: idx.EntryCount(), FileCount: idx.FileCount(),
	}
	if *showFiles {
		out.Files = make([]fileJSON, idx.FileCount())
		for i := range out.Files {
			f := idx.FileAt(i)
			out.Files[i] = fileJSON{ID: i, Path: f.Path, PayloadOffset: f.PayloadOffset, PayloadSize: f.PayloadSize, FirstEntry: f.FirstEntry, EntryCount: f.EntryCount, Mode: fmt.Sprintf("%#o", f.Mode), Flags: f.Flags}
		}
	}
	if *showEntries {
		out.Entries = make([]entryJSON, idx.EntryCount())
		for i := range out.Entries {
			e := idx.EntryAt(i)
			out.Entries[i] = entryJSON{ID: i, AbsoluteOffset: e.AbsoluteOffset, FileOffset: e.FileOffset, Length: e.Length, FileID: e.FileID, Digest: e.Digest.String(), Flags: e.Flags}
		}
	}
	var b []byte
	if *pretty {
		b, err = json.MarshalIndent(out, "", "  ")
	} else {
		b, err = json.Marshal(out)
	}
	if err != nil {
		fatal(err)
	}
	fmt.Println(string(b))
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "scas-inspect:", err)
	os.Exit(1)
}
