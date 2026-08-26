package store

import (
	"fmt"
	"io"
	"os"
	"sync"
)

// Object is a pinned random-access cache object. Read and Seek maintain a
// handle-local offset so descriptor-cached objects remain safe when multiple
// callers share the same immutable *os.File.
type Object struct {
	file   *os.File
	store  *Store
	key    objectKey
	size   int64
	shared bool
	once   sync.Once

	positionMu sync.Mutex
	position   int64
}

func (o *Object) Size() int64 { return o.size }

func (o *Object) Read(p []byte) (int, error) {
	o.positionMu.Lock()
	defer o.positionMu.Unlock()
	n, err := o.file.ReadAt(p, o.position)
	o.position += int64(n)
	return n, err
}

func (o *Object) ReadAt(p []byte, off int64) (int, error) { return o.file.ReadAt(p, off) }

func (o *Object) Seek(off int64, whence int) (int64, error) {
	o.positionMu.Lock()
	defer o.positionMu.Unlock()
	var next int64
	switch whence {
	case io.SeekStart:
		next = off
	case io.SeekCurrent:
		next = o.position + off
	case io.SeekEnd:
		next = o.size + off
	default:
		return o.position, fmt.Errorf("store: invalid seek whence %d", whence)
	}
	if next < 0 {
		return o.position, fmt.Errorf("store: negative seek position %d", next)
	}
	o.position = next
	return next, nil
}

func (o *Object) Close() error {
	if o == nil {
		return nil
	}
	var err error
	o.once.Do(func() {
		if o.shared {
			o.store.releaseShared(o.key)
			return
		}
		err = o.file.Close()
		o.store.unpin(o.key)
	})
	return err
}

var _ io.Reader = (*Object)(nil)
var _ io.ReaderAt = (*Object)(nil)
var _ io.Seeker = (*Object)(nil)
var _ io.Closer = (*Object)(nil)
