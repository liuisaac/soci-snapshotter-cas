//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package index

import (
	"fmt"
	"os"
	"syscall"
)

func mapFile(path string) ([]byte, func() error, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if info.Size() == 0 {
		f.Close()
		return nil, nil, fmt.Errorf("index: empty file")
	}
	data, err := syscall.Mmap(int(f.Fd()), 0, int(info.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	closeErr := f.Close()
	if err != nil {
		return nil, nil, fmt.Errorf("index: mmap: %w", err)
	}
	if closeErr != nil {
		_ = syscall.Munmap(data)
		return nil, nil, closeErr
	}
	return data, func() error { return syscall.Munmap(data) }, nil
}
