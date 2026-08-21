/*
   Copyright The Soci Snapshotter Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package cas

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sort"

	"golang.org/x/sys/unix"
)

// The CAS index is a standalone OCI blob (media type
// application/vnd.soci.cas-index.v1), referenced from the ztoc by digest. It is
// deliberately NOT embedded in the ztoc flatbuffer: keeping it separate means
// the ztoc schema (Version09) is untouched, and the index can be mmap'd so its
// bytes never enter the Go heap. That is the difference between "0% ztoc RAM
// growth" here and the ~11% growth of the earlier in-band fork.
//
// On-disk layout (all little-endian):
//
//	Header  (96 bytes)
//	Entry[] (44 bytes each, count entries), sorted ascending by Uoff,
//	        non-overlapping.
//
// Entries partition the uncompressed layer stream into content-defined chunks.

const (
	magic        = "SOCICAS\x00"
	IndexVersion = uint32(1)
	AlgoSHA256   = uint32(1)

	headerSize  = 96
	entryStride = 44

	// CASIndexMediaType is the OCI media type / artifactType of the CAS index blob.
	CASIndexMediaType = "application/vnd.soci.cas-index.v1"
)

// Header is the fixed 96-byte prefix of a CAS index blob.
type Header struct {
	Magic       [8]byte
	Version     uint32
	Algo        uint32
	Count       uint64
	EntryStride uint32
	_pad        uint32
	LayerDigest [32]byte // sha256 of the compressed layer this index describes
	ZtocDigest  [32]byte // sha256 of the ztoc blob this index rides alongside
}

// Entry is a single content-defined chunk: 44 bytes on disk.
type Entry struct {
	Uoff   uint64   // uncompressed offset of the first byte
	Length uint32   // chunk length in bytes
	Digest [32]byte // sha256 of the uncompressed chunk bytes
}

// End returns the exclusive end offset of the chunk.
func (e Entry) End() uint64 { return e.Uoff + uint64(e.Length) }

// DigestHex returns the lowercase hex sha256 with no algorithm prefix.
func (e Entry) DigestHex() string { return fmt.Sprintf("%x", e.Digest[:]) }

// WriteIndex serializes header + entries to w. entries must be sorted ascending
// by Uoff and non-overlapping (the caller — the build pass — produces them in
// stream order, so this holds by construction).
func WriteIndex(w io.Writer, layerDigest, ztocDigest [32]byte, entries []Entry) error {
	var h [headerSize]byte
	copy(h[0:8], magic)
	binary.LittleEndian.PutUint32(h[8:12], IndexVersion)
	binary.LittleEndian.PutUint32(h[12:16], AlgoSHA256)
	binary.LittleEndian.PutUint64(h[16:24], uint64(len(entries)))
	binary.LittleEndian.PutUint32(h[24:28], entryStride)
	// h[28:32] pad
	copy(h[32:64], layerDigest[:])
	copy(h[64:96], ztocDigest[:])
	if _, err := w.Write(h[:]); err != nil {
		return err
	}

	var eb [entryStride]byte
	for _, e := range entries {
		binary.LittleEndian.PutUint64(eb[0:8], e.Uoff)
		binary.LittleEndian.PutUint32(eb[8:12], e.Length)
		copy(eb[12:44], e.Digest[:])
		if _, err := w.Write(eb[:]); err != nil {
			return err
		}
	}
	return nil
}

// Index is a read-only, mmap-backed view of a CAS index blob. Its entry array
// is never copied to the heap; lookups index directly into the mapped bytes.
type Index struct {
	data  []byte // full mmap'd blob
	count int
	// entries points at data[headerSize:], reinterpreted on demand.
}

// OpenIndex mmaps the index blob at path. Close must be called to unmap.
func OpenIndex(path string) (*Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := int(fi.Size())
	if size < headerSize {
		return nil, fmt.Errorf("cas index too small: %d bytes", size)
	}
	data, err := unix.Mmap(int(f.Fd()), 0, size, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("mmap cas index: %w", err)
	}
	idx := &Index{data: data}
	if err := idx.validate(size); err != nil {
		unix.Munmap(data)
		return nil, err
	}
	return idx, nil
}

func (idx *Index) validate(size int) error {
	if string(idx.data[0:8]) != magic {
		return fmt.Errorf("bad cas index magic")
	}
	if v := binary.LittleEndian.Uint32(idx.data[8:12]); v != IndexVersion {
		return fmt.Errorf("unsupported cas index version %d", v)
	}
	if s := binary.LittleEndian.Uint32(idx.data[24:28]); s != entryStride {
		return fmt.Errorf("unexpected cas entry stride %d", s)
	}
	count := int(binary.LittleEndian.Uint64(idx.data[16:24]))
	if headerSize+count*entryStride != size {
		return fmt.Errorf("cas index size mismatch: header says %d entries, blob is %d bytes", count, size)
	}
	idx.count = count
	return nil
}

// Count returns the number of chunk entries.
func (idx *Index) Count() int { return idx.count }

// entryAt decodes the i-th entry directly from the mapped bytes.
func (idx *Index) entryAt(i int) Entry {
	b := idx.data[headerSize+i*entryStride:]
	var e Entry
	e.Uoff = binary.LittleEndian.Uint64(b[0:8])
	e.Length = binary.LittleEndian.Uint32(b[8:12])
	copy(e.Digest[:], b[12:44])
	return e
}

// Lookup returns the chunk entries that overlap the uncompressed byte range
// [start, end). Entries are sorted and non-overlapping, so this is a binary
// search for the first overlapping entry followed by a forward scan.
//
// A returned slice shorter than the covered range (or a gap between entries)
// means part of the range has no chunk — the caller must fall through to the
// span path for those bytes.
func (idx *Index) Lookup(start, end uint64) []Entry {
	if idx.count == 0 || end <= start {
		return nil
	}
	// first entry with End() > start
	i := sort.Search(idx.count, func(i int) bool {
		return idx.entryAt(i).End() > start
	})
	var out []Entry
	for ; i < idx.count; i++ {
		e := idx.entryAt(i)
		if e.Uoff >= end {
			break
		}
		out = append(out, e)
	}
	return out
}

// Digests returns the hex digests of every chunk. This materializes a slice
// (~layerSize/AvgChunkSize entries) and is intended for one-shot use at mount
// time (to Ref the content store); it is not on the read hot path.
func (idx *Index) Digests() []string {
	out := make([]string, idx.count)
	for i := 0; i < idx.count; i++ {
		out[i] = idx.entryAt(i).DigestHex()
	}
	return out
}

// Close unmaps the index.
func (idx *Index) Close() error {
	if idx.data == nil {
		return nil
	}
	err := unix.Munmap(idx.data)
	idx.data = nil
	return err
}

// BuildIndexFromReaderAt runs FastCDC over the uncompressed layer available via
// ra of length size, hashing each chunk. Using ReaderAt lets us hash the exact
// chunk bytes after the boundary is known without buffering the whole stream.
func BuildIndexFromReaderAt(ra io.ReaderAt, size int64) ([]Entry, error) {
	c := NewChunker(io.NewSectionReader(ra, 0, size))
	var entries []Entry
	buf := make([]byte, MaxChunkSize)
	for {
		ch, err := c.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		b := buf[:ch.Length]
		if _, err := ra.ReadAt(b, int64(ch.Offset)); err != nil && err != io.EOF {
			return nil, err
		}
		e := Entry{Uoff: ch.Offset, Length: ch.Length}
		e.Digest = sha256.Sum256(b)
		entries = append(entries, e)
	}
	return entries, nil
}
