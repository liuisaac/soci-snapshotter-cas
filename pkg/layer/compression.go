package layer

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"io"
)

// Compression identifies the input layer encoding understood by this
// reference implementation.
type Compression string

const (
	CompressionAuto Compression = "auto"
	CompressionGzip Compression = "gzip"
	CompressionNone Compression = "none"
)

// OpenTarStream returns an uncompressed tar reader and a close function. Auto
// detects gzip by its magic bytes; all other input is treated as plain tar.
func OpenTarStream(r io.Reader, compression Compression) (io.Reader, func() error, error) {
	br := bufio.NewReader(r)
	if compression == CompressionAuto {
		magic, err := br.Peek(2)
		if err != nil && err != io.EOF {
			return nil, nil, err
		}
		if len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
			compression = CompressionGzip
		} else {
			compression = CompressionNone
		}
	}
	switch compression {
	case CompressionNone:
		return br, func() error { return nil }, nil
	case CompressionGzip:
		gz, err := gzip.NewReader(br)
		if err != nil {
			return nil, nil, fmt.Errorf("layer: open gzip stream: %w", err)
		}
		return gz, gz.Close, nil
	default:
		return nil, nil, fmt.Errorf("layer: unsupported compression %q", compression)
	}
}
