// Package layer builds a semantic CAS index directly from an uncompressed tar
// stream. Regular-file payloads are independent chunking domains; tar metadata
// and padding remain sparse gaps served by the ordinary SOCI path.
package layer

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/chunker"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
)

// Options controls semantic file selection and chunking.
type Options struct {
	Chunker chunker.Config

	// TinyThreshold excludes regular files smaller than this value unless
	// IncludeTiny is true. Zero defaults to 4 KiB.
	TinyThreshold int64
	IncludeTiny   bool

	// WholeFileMax makes files at or below this size one object. Zero defaults
	// to the configured target chunk size.
	WholeFileMax int64

	LayerDigest digest.Digest
	ZTOCDigest  digest.Digest
}

// Stats summarizes a one-pass tar build.
type Stats struct {
	TarBytes         uint64
	RegularFiles     uint64
	ChunkedFiles     uint64
	WholeFiles       uint64
	SkippedTiny      uint64
	SkippedTinyBytes uint64
	IndexedBytes     uint64
	Entries          uint64
	Chunking         chunker.Stats
}

// Build consumes an uncompressed tar stream exactly once.
func Build(r io.Reader, opts Options) (*index.Manifest, Stats, error) {
	if r == nil {
		return nil, Stats{}, errors.New("layer: nil reader")
	}
	if opts.Chunker.Algorithm == "" {
		opts.Chunker = chunker.DefaultConfig()
	}
	if err := opts.Chunker.Validate(); err != nil {
		return nil, Stats{}, err
	}
	if opts.TinyThreshold == 0 {
		opts.TinyThreshold = 4 * chunker.KiB
	}
	if opts.TinyThreshold < 0 {
		return nil, Stats{}, fmt.Errorf("layer: negative tiny-file threshold")
	}
	if opts.WholeFileMax == 0 {
		opts.WholeFileMax = int64(chunker.MiB)
	}
	if opts.WholeFileMax < 0 {
		return nil, Stats{}, fmt.Errorf("layer: negative whole-file maximum")
	}

	counter := &countingReader{r: r}
	tr := tar.NewReader(counter)
	manifest := &index.Manifest{
		LayerDigest: opts.LayerDigest,
		ZTOCDigest:  opts.ZTOCDigest,
		Flags:       index.FlagChecksum | index.FlagFileScoped | index.FlagSparse,
	}
	var stats Stats

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, stats, fmt.Errorf("layer: read tar header at uncompressed offset %d: %w", counter.n, err)
		}
		payloadOffset := counter.n

		if !isRegular(hdr) {
			if err := discardExactly(tr, hdr.Size); err != nil {
				return nil, stats, fmt.Errorf("layer: consume non-regular entry %q: %w", hdr.Name, err)
			}
			continue
		}

		stats.RegularFiles++
		fileID := uint32(len(manifest.Files))
		file := index.File{
			Path:          hdr.Name,
			PayloadOffset: payloadOffset,
			PayloadSize:   uint64(hdr.Size),
			FirstEntry:    uint64(len(manifest.Entries)),
			Mode:          uint32(hdr.Mode),
			Flags:         index.FileRegular,
		}
		manifest.Files = append(manifest.Files, file)

		if hdr.Size == 0 {
			continue
		}
		if !opts.IncludeTiny && hdr.Size < opts.TinyThreshold {
			if err := discardExactly(tr, hdr.Size); err != nil {
				return nil, stats, fmt.Errorf("layer: consume tiny file %q: %w", hdr.Name, err)
			}
			manifest.Files[fileID].Flags |= index.FileSkippedTiny
			stats.SkippedTiny++
			stats.SkippedTinyBytes += uint64(hdr.Size)
			continue
		}

		emit := func(c chunker.Chunk) error {
			if c.Length <= 0 || c.Length > int(^uint32(0)) {
				return fmt.Errorf("layer: invalid chunk length %d for %q", c.Length, hdr.Name)
			}
			manifest.Entries = append(manifest.Entries, index.Entry{
				AbsoluteOffset: payloadOffset + uint64(c.Offset),
				FileOffset:     uint64(c.Offset),
				Length:         uint32(c.Length),
				FileID:         fileID,
				Digest:         c.Digest,
				Flags:          uint32(c.Flags),
			})
			return nil
		}

		var cstats chunker.Stats
		if hdr.Size <= opts.WholeFileMax {
			cstats, err = chunker.ProcessWhole(tr, hdr.Size, emit)
			manifest.Files[fileID].Flags |= index.FileWholeObject
			stats.WholeFiles++
		} else {
			cstats, err = chunker.Process(tr, hdr.Size, opts.Chunker, emit)
			manifest.Files[fileID].Flags |= index.FileChunked
			stats.ChunkedFiles++
		}
		if err != nil {
			return nil, stats, fmt.Errorf("layer: chunk file %q: %w", hdr.Name, err)
		}
		manifest.Files[fileID].EntryCount = uint32(len(manifest.Entries) - int(file.FirstEntry))
		accumulateChunkStats(&stats.Chunking, cstats)
	}

	stats.TarBytes = counter.n
	stats.Entries = uint64(len(manifest.Entries))
	stats.IndexedBytes = uint64(stats.Chunking.Bytes)
	manifest.IndexedBytes = stats.IndexedBytes
	if err := manifest.Validate(); err != nil {
		return nil, stats, err
	}
	return manifest, stats, nil
}

func isRegular(h *tar.Header) bool {
	return h.Typeflag == tar.TypeReg || h.Typeflag == tar.TypeRegA
}

func discardExactly(r io.Reader, size int64) error {
	if size <= 0 {
		return nil
	}
	n, err := io.CopyN(io.Discard, r, size)
	if err != nil {
		return fmt.Errorf("read %d of %d bytes: %w", n, size, err)
	}
	return nil
}

func accumulateChunkStats(dst *chunker.Stats, src chunker.Stats) {
	dst.Bytes += src.Bytes
	dst.Chunks += src.Chunks
	dst.SequenceCuts += src.SequenceCuts
	dst.GearCuts += src.GearCuts
	dst.ForcedCuts += src.ForcedCuts
	dst.TailCuts += src.TailCuts
	dst.WholeFileCuts += src.WholeFileCuts
}

type countingReader struct {
	r io.Reader
	n uint64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += uint64(n)
	return n, err
}
