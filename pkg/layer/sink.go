package layer

import (
	"errors"
	"io"
	"sync"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/index"
)

// Sink lets an existing decompression loop feed the semantic builder without a
// second inflate pass. Add Sink as one destination of an io.MultiWriter; Close
// after the producer reaches EOF, then call Result.
type Sink struct {
	writer *io.PipeWriter
	done   chan buildResult
	once   sync.Once
}

type buildResult struct {
	manifest *index.Manifest
	stats    Stats
	err      error
}

// NewSink starts a tar-aware builder behind an io.Pipe. The caller must Close
// or CloseWithError to release the goroutine.
func NewSink(opts Options) *Sink {
	reader, writer := io.Pipe()
	s := &Sink{writer: writer, done: make(chan buildResult, 1)}
	go func() {
		manifest, stats, err := Build(reader, opts)
		_ = reader.CloseWithError(err)
		s.done <- buildResult{manifest: manifest, stats: stats, err: err}
		close(s.done)
	}()
	return s
}

func (s *Sink) Write(p []byte) (int, error) {
	if s == nil || s.writer == nil {
		return 0, errors.New("layer: write to nil sink")
	}
	return s.writer.Write(p)
}

// Close signals a clean end of the uncompressed tar stream.
func (s *Sink) Close() error {
	if s == nil || s.writer == nil {
		return nil
	}
	var err error
	s.once.Do(func() { err = s.writer.Close() })
	return err
}

// CloseWithError aborts the consumer when the producer/decompressor fails.
func (s *Sink) CloseWithError(cause error) error {
	if s == nil || s.writer == nil {
		return nil
	}
	var err error
	s.once.Do(func() { err = s.writer.CloseWithError(cause) })
	return err
}

// Result waits for the builder result. Close or CloseWithError must be called
// first; calling Result while a producer is still active can intentionally
// block because backpressure is part of the one-pass design.
func (s *Sink) Result() (*index.Manifest, Stats, error) {
	if s == nil {
		return nil, Stats{}, errors.New("layer: nil sink")
	}
	result, ok := <-s.done
	if !ok {
		return nil, Stats{}, errors.New("layer: sink result already consumed")
	}
	return result.manifest, result.stats, result.err
}
