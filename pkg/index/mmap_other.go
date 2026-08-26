//go:build !(aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris)

package index

import "os"

func mapFile(path string) ([]byte, func() error, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	return data, func() error { return nil }, nil
}
