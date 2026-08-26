// Package index defines the standalone, mmap-friendly semantic CAS index.
package index

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
)

const (
	Magic     = "SCASIDX2"
	Version   = uint32(2)
	MediaType = "application/vnd.soci.semantic-cas-index.v2"

	headerSize   = 160
	entrySize    = 64
	fileSize     = 64
	checksumSize = sha256.Size
)

// Header flags.
const (
	FlagChecksum uint64 = 1 << iota
	FlagFileScoped
	FlagSparse
)

// File flags.
const (
	FileRegular uint32 = 1 << iota
	FileWholeObject
	FileChunked
	FileSkippedTiny
)

// Entry is a content-addressed payload range. AbsoluteOffset is measured in
// the uncompressed tar stream; FileOffset is measured in the regular file.
type Entry struct {
	AbsoluteOffset uint64
	FileOffset     uint64
	Length         uint32
	FileID         uint32
	Digest         digest.Digest
	Flags          uint32
}

func (e Entry) End() uint64 { return e.AbsoluteOffset + uint64(e.Length) }

// File records the semantic boundary that owns a group of entries.
type File struct {
	Path          string
	PayloadOffset uint64
	PayloadSize   uint64
	FirstEntry    uint64
	EntryCount    uint32
	Mode          uint32
	Flags         uint32
}

func (f File) End() uint64 { return f.PayloadOffset + f.PayloadSize }

// Manifest is the mutable in-memory form written by the build path.
type Manifest struct {
	LayerDigest  digest.Digest
	ZTOCDigest   digest.Digest
	Flags        uint64
	IndexedBytes uint64
	Entries      []Entry
	Files        []File
}

// Validate checks ordering, ownership, bounds, and summary invariants.
func (m *Manifest) Validate() error {
	if m == nil {
		return errors.New("index: nil manifest")
	}
	var indexed uint64
	var previousEnd uint64
	var stringBytes uint64
	for i, f := range m.Files {
		if len(f.Path) > math.MaxUint32 {
			return fmt.Errorf("index: file %d path is too long", i)
		}
		stringBytes += uint64(len(f.Path))
		if stringBytes > math.MaxUint32 {
			return errors.New("index: path table exceeds 4 GiB")
		}
	}
	for i, e := range m.Entries {
		if e.Length == 0 {
			return fmt.Errorf("index: entry %d has zero length", i)
		}
		if int(e.FileID) >= len(m.Files) {
			return fmt.Errorf("index: entry %d references missing file %d", i, e.FileID)
		}
		if i > 0 && e.AbsoluteOffset < previousEnd {
			return fmt.Errorf("index: entry %d overlaps or is out of order", i)
		}
		f := m.Files[e.FileID]
		if e.AbsoluteOffset < f.PayloadOffset || e.End() > f.End() {
			return fmt.Errorf("index: entry %d lies outside file %q", i, f.Path)
		}
		if e.FileOffset != e.AbsoluteOffset-f.PayloadOffset {
			return fmt.Errorf("index: entry %d file offset mismatch", i)
		}
		previousEnd = e.End()
		indexed += uint64(e.Length)
	}
	for i, f := range m.Files {
		if f.EntryCount == 0 {
			continue
		}
		last := f.FirstEntry + uint64(f.EntryCount)
		if f.FirstEntry >= uint64(len(m.Entries)) || last > uint64(len(m.Entries)) {
			return fmt.Errorf("index: file %d has invalid entry range", i)
		}
		for j := f.FirstEntry; j < last; j++ {
			if m.Entries[j].FileID != uint32(i) {
				return fmt.Errorf("index: file %d entry range includes entry owned by file %d", i, m.Entries[j].FileID)
			}
		}
	}
	if m.IndexedBytes != 0 && m.IndexedBytes != indexed {
		return fmt.Errorf("index: indexed byte summary says %d, entries total %d", m.IndexedBytes, indexed)
	}
	m.IndexedBytes = indexed
	m.Flags |= FlagChecksum | FlagFileScoped | FlagSparse
	return nil
}

// WriteFile atomically serializes m to path.
func WriteFile(path string, m *Manifest) error {
	if err := m.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".scas-index-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		tmp.Close()
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if err := WriteTo(tmp, m); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	ok = true
	return nil
}

// WriteTo writes a checksummed v2 index to w.
func WriteTo(w io.Writer, m *Manifest) error {
	if err := m.Validate(); err != nil {
		return err
	}
	stringsLength := uint64(0)
	for _, f := range m.Files {
		stringsLength += uint64(len(f.Path))
	}
	entriesOffset := uint64(headerSize)
	filesOffset, ok := checkedAdd(entriesOffset, uint64(len(m.Entries))*entrySize)
	if !ok {
		return errors.New("index: entry section size overflow")
	}
	stringsOffset, ok := checkedAdd(filesOffset, uint64(len(m.Files))*fileSize)
	if !ok {
		return errors.New("index: file section size overflow")
	}
	checksumOffset, ok := checkedAdd(stringsOffset, stringsLength)
	if !ok {
		return errors.New("index: string section size overflow")
	}

	var h [headerSize]byte
	copy(h[0:8], Magic)
	binary.LittleEndian.PutUint32(h[8:12], Version)
	binary.LittleEndian.PutUint32(h[12:16], headerSize)
	binary.LittleEndian.PutUint32(h[16:20], entrySize)
	binary.LittleEndian.PutUint32(h[20:24], fileSize)
	binary.LittleEndian.PutUint64(h[24:32], m.Flags)
	binary.LittleEndian.PutUint64(h[32:40], uint64(len(m.Entries)))
	binary.LittleEndian.PutUint64(h[40:48], uint64(len(m.Files)))
	binary.LittleEndian.PutUint64(h[48:56], m.IndexedBytes)
	binary.LittleEndian.PutUint64(h[56:64], entriesOffset)
	binary.LittleEndian.PutUint64(h[64:72], filesOffset)
	binary.LittleEndian.PutUint64(h[72:80], stringsOffset)
	binary.LittleEndian.PutUint64(h[80:88], stringsLength)
	copy(h[88:120], m.LayerDigest[:])
	copy(h[120:152], m.ZTOCDigest[:])
	binary.LittleEndian.PutUint64(h[152:160], checksumOffset)

	hasher := sha256.New()
	mw := io.MultiWriter(w, hasher)
	if _, err := mw.Write(h[:]); err != nil {
		return err
	}

	var eb [entrySize]byte
	for _, e := range m.Entries {
		clear(eb[:])
		binary.LittleEndian.PutUint64(eb[0:8], e.AbsoluteOffset)
		binary.LittleEndian.PutUint64(eb[8:16], e.FileOffset)
		binary.LittleEndian.PutUint32(eb[16:20], e.Length)
		binary.LittleEndian.PutUint32(eb[20:24], e.FileID)
		copy(eb[24:56], e.Digest[:])
		binary.LittleEndian.PutUint32(eb[56:60], e.Flags)
		if _, err := mw.Write(eb[:]); err != nil {
			return err
		}
	}

	pathOffset := uint32(0)
	var fb [fileSize]byte
	for _, f := range m.Files {
		clear(fb[:])
		binary.LittleEndian.PutUint64(fb[0:8], f.PayloadOffset)
		binary.LittleEndian.PutUint64(fb[8:16], f.PayloadSize)
		binary.LittleEndian.PutUint64(fb[16:24], f.FirstEntry)
		binary.LittleEndian.PutUint32(fb[24:28], f.EntryCount)
		binary.LittleEndian.PutUint32(fb[28:32], pathOffset)
		binary.LittleEndian.PutUint32(fb[32:36], uint32(len(f.Path)))
		binary.LittleEndian.PutUint32(fb[36:40], f.Mode)
		binary.LittleEndian.PutUint32(fb[40:44], f.Flags)
		if _, err := mw.Write(fb[:]); err != nil {
			return err
		}
		pathOffset += uint32(len(f.Path))
	}
	for _, f := range m.Files {
		if _, err := io.WriteString(mw, f.Path); err != nil {
			return err
		}
	}
	_, err := w.Write(hasher.Sum(nil))
	return err
}

// Reader is a read-only view over an mmap-backed index.
type Reader struct {
	data          []byte
	closeData     func() error
	flags         uint64
	entries       int
	files         int
	indexed       uint64
	entriesOffset int
	filesOffset   int
	stringsOffset int
	stringsLength int
	layerDigest   digest.Digest
	ztocDigest    digest.Digest
}

// Open maps and fully validates path, including its SHA-256 checksum.
func Open(path string) (*Reader, error) {
	data, closeFn, err := mapFile(path)
	if err != nil {
		return nil, err
	}
	r := &Reader{data: data, closeData: closeFn}
	if err := r.validate(); err != nil {
		_ = closeFn()
		return nil, err
	}
	return r, nil
}

func (r *Reader) validate() error {
	if len(r.data) < headerSize+checksumSize {
		return fmt.Errorf("index: blob too small: %d", len(r.data))
	}
	if string(r.data[0:8]) != Magic {
		return errors.New("index: bad magic")
	}
	if got := binary.LittleEndian.Uint32(r.data[8:12]); got != Version {
		return fmt.Errorf("index: unsupported version %d", got)
	}
	if binary.LittleEndian.Uint32(r.data[12:16]) != headerSize || binary.LittleEndian.Uint32(r.data[16:20]) != entrySize || binary.LittleEndian.Uint32(r.data[20:24]) != fileSize {
		return errors.New("index: incompatible record sizes")
	}
	r.flags = binary.LittleEndian.Uint64(r.data[24:32])
	entryCount := binary.LittleEndian.Uint64(r.data[32:40])
	fileCount := binary.LittleEndian.Uint64(r.data[40:48])
	r.indexed = binary.LittleEndian.Uint64(r.data[48:56])
	entriesOffset := binary.LittleEndian.Uint64(r.data[56:64])
	filesOffset := binary.LittleEndian.Uint64(r.data[64:72])
	stringsOffset := binary.LittleEndian.Uint64(r.data[72:80])
	stringsLength := binary.LittleEndian.Uint64(r.data[80:88])
	copy(r.layerDigest[:], r.data[88:120])
	copy(r.ztocDigest[:], r.data[120:152])
	checksumOffset := binary.LittleEndian.Uint64(r.data[152:160])

	maxInt := uint64(^uint(0) >> 1)
	if entryCount > maxInt || fileCount > maxInt || entriesOffset > maxInt || filesOffset > maxInt || stringsOffset > maxInt || stringsLength > maxInt || checksumOffset > maxInt {
		return errors.New("index: count or offset exceeds platform limits")
	}
	entryBytes, ok := checkedMul(entryCount, entrySize)
	if !ok {
		return errors.New("index: entry section overflow")
	}
	expectedFiles, ok := checkedAdd(entriesOffset, entryBytes)
	if !ok {
		return errors.New("index: entry section overflow")
	}
	fileBytes, ok := checkedMul(fileCount, fileSize)
	if !ok {
		return errors.New("index: file section overflow")
	}
	expectedStrings, ok := checkedAdd(filesOffset, fileBytes)
	if !ok {
		return errors.New("index: file section overflow")
	}
	if entriesOffset != headerSize || filesOffset != expectedFiles || stringsOffset != expectedStrings {
		return errors.New("index: invalid section offsets")
	}
	expectedChecksum, ok := checkedAdd(stringsOffset, stringsLength)
	if !ok || checksumOffset != expectedChecksum {
		return errors.New("index: invalid checksum offset")
	}
	endOffset, ok := checkedAdd(checksumOffset, checksumSize)
	if !ok || endOffset != uint64(len(r.data)) {
		return errors.New("index: invalid checksum offset or file size")
	}
	r.entries = int(entryCount)
	r.files = int(fileCount)
	r.entriesOffset = int(entriesOffset)
	r.filesOffset = int(filesOffset)
	r.stringsOffset = int(stringsOffset)
	r.stringsLength = int(stringsLength)
	if r.flags&FlagChecksum == 0 {
		return errors.New("index: checksum flag missing")
	}
	checksumAt := int(checksumOffset)
	actual := sha256.Sum256(r.data[:checksumAt])
	if actual != digest.Digest(r.data[checksumAt:checksumAt+checksumSize]) {
		return errors.New("index: checksum mismatch")
	}

	decodedFiles := make([]File, r.files)
	for i := 0; i < r.files; i++ {
		f, err := r.decodeFile(i)
		if err != nil {
			return fmt.Errorf("index: invalid file %d: %w", i, err)
		}
		if f.EntryCount > 0 {
			last := f.FirstEntry + uint64(f.EntryCount)
			if f.FirstEntry >= uint64(r.entries) || last > uint64(r.entries) {
				return fmt.Errorf("index: file %d has invalid entry range", i)
			}
		}
		decodedFiles[i] = f
	}

	var previousEnd uint64
	var total uint64
	for i := 0; i < r.entries; i++ {
		e := r.EntryAt(i)
		if e.Length == 0 || int(e.FileID) >= r.files {
			return fmt.Errorf("index: invalid entry %d", i)
		}
		if i > 0 && e.AbsoluteOffset < previousEnd {
			return fmt.Errorf("index: unsorted/overlapping entry %d", i)
		}
		f := decodedFiles[e.FileID]
		if e.AbsoluteOffset < f.PayloadOffset || e.End() > f.End() || e.FileOffset != e.AbsoluteOffset-f.PayloadOffset {
			return fmt.Errorf("index: entry %d outside owning file", i)
		}
		previousEnd = e.End()
		total += uint64(e.Length)
	}
	for i, f := range decodedFiles {
		for j := f.FirstEntry; j < f.FirstEntry+uint64(f.EntryCount); j++ {
			if r.EntryAt(int(j)).FileID != uint32(i) {
				return fmt.Errorf("index: file %d entry range contains foreign entry %d", i, j)
			}
		}
	}
	if total != r.indexed {
		return fmt.Errorf("index: indexed byte mismatch: header %d, entries %d", r.indexed, total)
	}
	return nil
}

func checkedAdd(a, b uint64) (uint64, bool) {
	if a > math.MaxUint64-b {
		return 0, false
	}
	return a + b, true
}

func checkedMul(a, b uint64) (uint64, bool) {
	if a != 0 && b > math.MaxUint64/a {
		return 0, false
	}
	return a * b, true
}

func (r *Reader) Flags() uint64              { return r.flags }
func (r *Reader) EntryCount() int            { return r.entries }
func (r *Reader) FileCount() int             { return r.files }
func (r *Reader) IndexedBytes() uint64       { return r.indexed }
func (r *Reader) LayerDigest() digest.Digest { return r.layerDigest }
func (r *Reader) ZTOCDigest() digest.Digest  { return r.ztocDigest }

// EntryAt decodes one fixed-width entry directly from mapped bytes.
func (r *Reader) EntryAt(i int) Entry {
	if i < 0 || i >= r.entries {
		panic("index: entry index out of range")
	}
	b := r.data[r.entriesOffset+i*entrySize:]
	var e Entry
	e.AbsoluteOffset = binary.LittleEndian.Uint64(b[0:8])
	e.FileOffset = binary.LittleEndian.Uint64(b[8:16])
	e.Length = binary.LittleEndian.Uint32(b[16:20])
	e.FileID = binary.LittleEndian.Uint32(b[20:24])
	copy(e.Digest[:], b[24:56])
	e.Flags = binary.LittleEndian.Uint32(b[56:60])
	return e
}

// FileAt decodes one file record and references its path in the string table.
func (r *Reader) FileAt(i int) File {
	f, err := r.decodeFile(i)
	if err != nil {
		panic(err)
	}
	return f
}

func (r *Reader) decodeFile(i int) (File, error) {
	if i < 0 || i >= r.files {
		return File{}, fmt.Errorf("index: file index %d out of range", i)
	}
	b := r.data[r.filesOffset+i*fileSize:]
	pathOffset := uint64(binary.LittleEndian.Uint32(b[28:32]))
	pathLength := uint64(binary.LittleEndian.Uint32(b[32:36]))
	if pathOffset > uint64(r.stringsLength) || pathLength > uint64(r.stringsLength)-pathOffset {
		return File{}, errors.New("path bounds exceed string table")
	}
	var f File
	f.PayloadOffset = binary.LittleEndian.Uint64(b[0:8])
	f.PayloadSize = binary.LittleEndian.Uint64(b[8:16])
	f.FirstEntry = binary.LittleEndian.Uint64(b[16:24])
	f.EntryCount = binary.LittleEndian.Uint32(b[24:28])
	start := r.stringsOffset + int(pathOffset)
	f.Path = string(r.data[start : start+int(pathLength)])
	f.Mode = binary.LittleEndian.Uint32(b[36:40])
	f.Flags = binary.LittleEndian.Uint32(b[40:44])
	return f, nil
}

// Lookup returns entries overlapping [start,end). Gaps intentionally indicate
// bytes that must be served by the ordinary SOCI span path.
func (r *Reader) Lookup(start, end uint64) []Entry {
	return r.LookupInto(nil, start, end)
}

// LookupInto appends entries overlapping [start,end) to caller-owned storage.
// The returned slice may reuse dst and is suitable for hot read paths.
func (r *Reader) LookupInto(dst []Entry, start, end uint64) []Entry {
	dst = dst[:0]
	if end <= start || r.entries == 0 {
		return dst
	}
	i := sort.Search(r.entries, func(i int) bool { return r.EntryAt(i).End() > start })
	for ; i < r.entries; i++ {
		e := r.EntryAt(i)
		if e.AbsoluteOffset >= end {
			break
		}
		dst = append(dst, e)
	}
	return dst
}

// Entries materializes all entries for diagnostics and one-shot operations.
func (r *Reader) Entries() []Entry {
	out := make([]Entry, r.entries)
	for i := range out {
		out[i] = r.EntryAt(i)
	}
	return out
}

// Files materializes all file records for diagnostics.
func (r *Reader) Files() []File {
	out := make([]File, r.files)
	for i := range out {
		out[i] = r.FileAt(i)
	}
	return out
}

func (r *Reader) Close() error {
	if r == nil || r.closeData == nil {
		return nil
	}
	err := r.closeData()
	r.closeData = nil
	r.data = nil
	return err
}
