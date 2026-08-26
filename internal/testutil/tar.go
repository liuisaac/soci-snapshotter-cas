package testutil

import (
	"archive/tar"
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"time"
)

type TarFile struct {
	Name    string
	Data    []byte
	Mode    int64
	ModTime time.Time
}

func BuildTar(files []TarFile) ([]byte, error) {
	var out bytes.Buffer
	tw := tar.NewWriter(&out)
	for _, f := range files {
		mode := f.Mode
		if mode == 0 {
			mode = 0o644
		}
		mtime := f.ModTime
		if mtime.IsZero() {
			mtime = time.Unix(1, 0).UTC()
		}
		h := &tar.Header{Name: f.Name, Mode: mode, Size: int64(len(f.Data)), Typeflag: tar.TypeReg, ModTime: mtime}
		if err := tw.WriteHeader(h); err != nil {
			return nil, err
		}
		if _, err := tw.Write(f.Data); err != nil {
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func RandomBytes(size int, seed int64) []byte {
	r := rand.New(rand.NewSource(seed))
	p := make([]byte, size)
	if _, err := r.Read(p); err != nil {
		panic(err)
	}
	return p
}

type CountingReaderAt struct {
	Data  []byte
	Reads int
	Bytes int
}

func (r *CountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.Reads++
	if off < 0 || off >= int64(len(r.Data)) {
		return 0, io.EOF
	}
	n := copy(p, r.Data[off:])
	r.Bytes += n
	if n != len(p) {
		return n, io.EOF
	}
	return n, nil
}

func Must(err error) {
	if err != nil {
		panic(err)
	}
}

func RequireRange(data []byte, off uint64, length uint32) []byte {
	end := off + uint64(length)
	if end > uint64(len(data)) {
		panic(fmt.Sprintf("range [%d,%d) exceeds %d", off, end, len(data)))
	}
	return data[off:end]
}
