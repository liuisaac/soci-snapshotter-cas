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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Store is a node-global, content-addressed cache of *uncompressed* chunk
// bytes. Its key is the sha256 of the chunk content, so identical content
// shared across layers is stored exactly once — this is where the disk (and
// therefore network) saving comes from. Stock SOCI caches N copies of shared
// content (one per layer's span cache); this stores 1.
//
// Layout: <root>/<algo>/<d[0:2]>/<d>
//
// Engineering decisions locked for this scaffold:
//
//   - Residency is checked by *trying to open* the file, never stat() — a
//     stat/open TOCTOU would let the janitor unlink between the two.
//   - Publish is tmp-write -> sha256 gate -> atomic rename, with NO fsync. A
//     crash leaves an orphan tmp file that the janitor reaps; we never expose a
//     torn blob because the rename is atomic and the content is verified first.
//   - Refcounts are DERIVED from currently-mounted layers via Ref/Unref and are
//     never persisted. A digest that drops to zero refs is reapable only after
//     a grace TTL (so a quick unmount/remount doesn't thrash the disk).
//   - An open reader fd keeps the inode alive across a janitor unlink (POSIX),
//     so in-flight reads are never broken by GC.
type Store struct {
	root string
	algo string
	ttl  time.Duration

	mu       sync.Mutex
	refs     map[string]int       // digest -> live layer refcount
	zeroedAt map[string]time.Time // digest -> time refcount last hit zero

	stop chan struct{}
	once sync.Once
}

// StoreConfig configures a Store.
type StoreConfig struct {
	// Root is the content store directory. Created if absent.
	Root string
	// TTL is the grace period a zero-ref chunk survives before the janitor may
	// reap it. Zero uses a default.
	TTL time.Duration
	// SweepInterval is how often the janitor runs. Zero disables the janitor
	// (useful for tests / the build path, which only publishes).
	SweepInterval time.Duration
}

const (
	defaultTTL           = 10 * time.Minute
	defaultSweepInterval = 2 * time.Minute
)

// NewStore opens (creating if needed) a content store rooted at cfg.Root.
func NewStore(cfg StoreConfig) (*Store, error) {
	if cfg.Root == "" {
		return nil, fmt.Errorf("cas: store root is required")
	}
	if cfg.TTL == 0 {
		cfg.TTL = defaultTTL
	}
	algo := "sha256"
	if err := os.MkdirAll(filepath.Join(cfg.Root, algo), 0700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(cfg.Root, "tmp"), 0700); err != nil {
		return nil, err
	}
	s := &Store{
		root:     cfg.Root,
		algo:     algo,
		ttl:      cfg.TTL,
		refs:     make(map[string]int),
		zeroedAt: make(map[string]time.Time),
		stop:     make(chan struct{}),
	}
	if cfg.SweepInterval > 0 {
		go s.janitor(cfg.SweepInterval)
	}
	return s, nil
}

// path returns the on-disk path for a hex digest.
func (s *Store) path(digestHex string) string {
	if len(digestHex) < 2 {
		return filepath.Join(s.root, s.algo, "_", digestHex)
	}
	return filepath.Join(s.root, s.algo, digestHex[0:2], digestHex)
}

// Open returns an *os.File for the chunk, or an error if not resident. The
// caller owns the fd and must Close it. Holding the fd keeps the content alive
// even if the janitor unlinks it concurrently.
func (s *Store) Open(digestHex string) (*os.File, error) {
	return os.Open(s.path(digestHex))
}

// Has reports residency by trying to open (not stat) to avoid TOCTOU.
func (s *Store) Has(digestHex string) bool {
	f, err := s.Open(digestHex)
	if err != nil {
		return false
	}
	f.Close()
	return true
}

// Publish writes data under its content digest if not already present. It
// verifies sha256(data) == digestHex before the atomic rename, so a corrupt
// write can never become resident. Returns nil if the blob is already present.
func (s *Store) Publish(digestHex string, data []byte) error {
	sum := sha256.Sum256(data)
	if got := fmt.Sprintf("%x", sum[:]); got != digestHex {
		return fmt.Errorf("cas: publish digest mismatch: claimed %s, computed %s", digestHex, got)
	}
	final := s.path(digestHex)
	if s.Has(digestHex) {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(final), 0700); err != nil {
		return err
	}
	// Unique tmp name per writer so concurrent publishers don't collide.
	tmp, err := os.CreateTemp(filepath.Join(s.root, "tmp"), digestHex+".*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	// No fsync: an unclean shutdown may drop the bytes, but rename is atomic and
	// the content was verified, so we never expose a torn or wrong blob.
	if err := os.Rename(tmpName, final); err != nil {
		// Lost a publish race (another writer created it): treat as success.
		if s.Has(digestHex) {
			os.Remove(tmpName)
			return nil
		}
		os.Remove(tmpName)
		return err
	}
	return nil
}

// Ref increments the live refcount for each digest (called when a layer that
// references these chunks is mounted). Digests are the per-layer index's chunk
// digests.
func (s *Store) Ref(digests []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range digests {
		s.refs[d]++
		delete(s.zeroedAt, d)
	}
}

// Unref decrements refcounts (called on unmount). A digest reaching zero starts
// its TTL grace timer.
func (s *Store) Unref(digests []string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range digests {
		if s.refs[d] > 0 {
			s.refs[d]--
		}
		if s.refs[d] == 0 {
			delete(s.refs, d)
			s.zeroedAt[d] = now
		}
	}
}

// janitor periodically reaps zero-ref chunks whose grace TTL has expired, plus
// stale tmp files from crashed publishers.
func (s *Store) janitor(interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case now := <-t.C:
			s.sweep(now)
		}
	}
}

func (s *Store) sweep(now time.Time) {
	s.mu.Lock()
	var reap []string
	for d, z := range s.zeroedAt {
		if now.Sub(z) >= s.ttl {
			reap = append(reap, d)
		}
	}
	for _, d := range reap {
		delete(s.zeroedAt, d)
	}
	s.mu.Unlock()

	for _, d := range reap {
		// Unlink is safe w.r.t. in-flight reads: any open fd keeps the inode.
		os.Remove(s.path(d))
	}

	// Reap orphaned tmp files older than the TTL.
	tmpDir := filepath.Join(s.root, "tmp")
	ents, err := os.ReadDir(tmpDir)
	if err != nil {
		return
	}
	for _, e := range ents {
		info, err := e.Info()
		if err != nil {
			continue
		}
		if now.Sub(info.ModTime()) >= s.ttl {
			os.Remove(filepath.Join(tmpDir, e.Name()))
		}
	}
}

// Close stops the janitor. It does not delete content.
func (s *Store) Close() error {
	s.once.Do(func() { close(s.stop) })
	return nil
}
