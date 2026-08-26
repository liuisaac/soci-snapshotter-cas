// Package store implements a node-local, namespaced, content-addressed cache
// with atomic verified publication and byte-capped LRU-2 eviction.
package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
)

var (
	ErrNotFound = errors.New("store: object not found")
	ErrCorrupt  = errors.New("store: corrupt object")
	ErrQuota    = errors.New("store: object exceeds cache quota")
)

// Config controls durability, isolation, verification, and capacity.
type Config struct {
	Root string

	// MaxBytes is the node-wide hard cap. Zero means unlimited.
	MaxBytes int64

	// NamespaceMaxBytes optionally overrides the cap for individual trust
	// domains. A missing or zero entry means no separate namespace cap.
	NamespaceMaxBytes map[string]int64

	// VerifyOnOpen hashes an object before its first use after process start.
	// Publication always verifies regardless of this setting.
	VerifyOnOpen bool

	// SyncOnPublish fsyncs temporary content before the atomic rename.
	SyncOnPublish bool

	// MaxOpenFiles enables an LRU cache of immutable object descriptors. Zero
	// disables descriptor caching. A production node should normally use
	// 128-1024 depending on its file-descriptor budget.
	MaxOpenFiles int

	Clock func() time.Time
}

// Stats is a point-in-time cache summary.
type Stats struct {
	Objects     int
	OpenFiles   int
	Bytes       int64
	Hits        uint64
	Misses      uint64
	Puts        uint64
	Evictions   uint64
	Corruptions uint64
	Namespaces  map[string]int64
}

type objectKey struct {
	namespace string
	digest    digest.Digest
}

type metadata struct {
	key      objectKey
	path     string
	size     int64
	last     int64
	second   int64
	accesses uint32
	pins     int
	verified bool
}

type fdEntry struct {
	file *os.File
	refs int
	last int64
}

// Store owns the cache metadata and object directory.
type Store struct {
	cfg Config

	mu       sync.Mutex
	objects  map[objectKey]*metadata
	total    int64
	nsTotals map[string]int64
	fds      map[objectKey]*fdEntry

	hits        atomic.Uint64
	misses      atomic.Uint64
	puts        atomic.Uint64
	evictions   atomic.Uint64
	corruptions atomic.Uint64
}

// Open creates or scans a cache root.
func Open(cfg Config) (*Store, error) {
	if strings.TrimSpace(cfg.Root) == "" {
		return nil, errors.New("store: root is required")
	}
	if cfg.MaxBytes < 0 {
		return nil, errors.New("store: MaxBytes cannot be negative")
	}
	if cfg.MaxOpenFiles < 0 {
		return nil, errors.New("store: MaxOpenFiles cannot be negative")
	}
	for ns, cap := range cfg.NamespaceMaxBytes {
		if strings.TrimSpace(ns) == "" || cap < 0 {
			return nil, fmt.Errorf("store: invalid namespace quota for %q", ns)
		}
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if err := os.MkdirAll(filepath.Join(cfg.Root, "namespaces"), 0o700); err != nil {
		return nil, err
	}
	s := &Store{
		cfg:      cfg,
		objects:  make(map[objectKey]*metadata),
		nsTotals: make(map[string]int64),
		fds:      make(map[objectKey]*fdEntry),
	}
	if err := s.scan(); err != nil {
		return nil, err
	}
	if err := s.evictToLimits(""); err != nil && !errors.Is(err, ErrQuota) {
		return nil, err
	}
	return s, nil
}

func (s *Store) scan() error {
	root := filepath.Join(s.cfg.Root, "namespaces")
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, nsEntry := range entries {
		if !nsEntry.IsDir() {
			continue
		}
		nsRoot := filepath.Join(root, nsEntry.Name())
		nameBytes, err := os.ReadFile(filepath.Join(nsRoot, "namespace.txt"))
		if err != nil {
			continue
		}
		namespace := strings.TrimSpace(string(nameBytes))
		if namespace == "" || namespaceID(namespace) != nsEntry.Name() {
			continue
		}
		_ = filepath.WalkDir(filepath.Join(nsRoot, "tmp"), func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				_ = os.Remove(path)
			}
			return nil
		})
		objectsRoot := filepath.Join(nsRoot, "objects", "sha256")
		_ = filepath.WalkDir(objectsRoot, func(path string, d os.DirEntry, walkErr error) error {
			if walkErr != nil || d.IsDir() {
				return nil
			}
			info, err := d.Info()
			if err != nil || !info.Mode().IsRegular() {
				return nil
			}
			name := d.Name()
			dg, err := digest.Parse(name)
			if err != nil {
				return nil
			}
			key := objectKey{namespace: namespace, digest: dg}
			stamp := info.ModTime().UnixNano()
			m := &metadata{key: key, path: path, size: info.Size(), last: stamp, accesses: 1}
			s.objects[key] = m
			s.total += info.Size()
			s.nsTotals[namespace] += info.Size()
			return nil
		})
	}
	return nil
}

// Put verifies and atomically publishes exactly size bytes under dg.
func (s *Store) Put(ctx context.Context, namespace string, dg digest.Digest, r io.Reader, size int64) error {
	if err := validateNamespace(namespace); err != nil {
		return err
	}
	if r == nil {
		return errors.New("store: nil reader")
	}
	if size < 0 {
		return fmt.Errorf("store: negative object size %d", size)
	}
	if limit := s.namespaceLimit(namespace); limit > 0 && size > limit {
		return ErrQuota
	}
	if s.cfg.MaxBytes > 0 && size > s.cfg.MaxBytes {
		return ErrQuota
	}
	key := objectKey{namespace: namespace, digest: dg}

	s.mu.Lock()
	if existing := s.objects[key]; existing != nil && existing.size == size {
		existing.pins++
		s.touchLocked(existing)
		path, alreadyVerified := existing.path, existing.verified
		s.mu.Unlock()
		f, openErr := os.Open(path)
		valid := false
		if openErr == nil {
			if info, statErr := f.Stat(); statErr == nil && info.Size() == size {
				if alreadyVerified {
					valid = true
				} else if actual, hashErr := hashFile(f); hashErr == nil && actual == dg {
					valid = true
				}
			}
			_ = f.Close()
		}
		if valid && !alreadyVerified {
			s.mu.Lock()
			if current := s.objects[key]; current != nil {
				current.verified = true
			}
			s.mu.Unlock()
		}
		s.unpin(key)
		if valid {
			return nil
		}
		s.invalidate(key)
	} else {
		s.mu.Unlock()
	}

	nsRoot, err := s.ensureNamespace(namespace)
	if err != nil {
		return err
	}
	tmpDir := filepath.Join(nsRoot, "tmp")
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(tmpDir, dg.String()+".*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	committed := false
	defer func() {
		_ = tmp.Close()
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}

	h := sha256.New()
	lr := &io.LimitedReader{R: &contextReader{ctx: ctx, r: r}, N: size + 1}
	n, copyErr := io.Copy(io.MultiWriter(tmp, h), lr)
	if copyErr != nil {
		return copyErr
	}
	if n != size {
		return fmt.Errorf("store: expected exactly %d bytes, received %d", size, n)
	}
	var actual digest.Digest
	copy(actual[:], h.Sum(nil))
	if actual != dg {
		return fmt.Errorf("%w: claimed %s, computed %s", ErrCorrupt, dg, actual)
	}
	if s.cfg.SyncOnPublish {
		if err := tmp.Sync(); err != nil {
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}

	final := s.objectPath(namespace, dg)
	if err := os.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		return err
	}
	// Replacing an existing path is safe: both publishers passed the same
	// digest gate, so the bytes are identical.
	if err := os.Rename(tmpPath, final); err != nil {
		return err
	}
	committed = true

	info, err := os.Stat(final)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if old := s.objects[key]; old != nil {
		s.total -= old.size
		s.nsTotals[namespace] -= old.size
	}
	m := &metadata{key: key, path: final, size: info.Size(), verified: true}
	s.touchLocked(m)
	s.objects[key] = m
	s.total += m.size
	s.nsTotals[namespace] += m.size
	s.mu.Unlock()
	s.puts.Add(1)
	return s.evictToLimits(namespace)
}

// PutBytes publishes p under its computed content digest and returns it.
func (s *Store) PutBytes(ctx context.Context, namespace string, p []byte) (digest.Digest, error) {
	dg := digest.Sum(p)
	return dg, s.Put(ctx, namespace, dg, bytes.NewReader(p), int64(len(p)))
}

// OpenObject pins and opens one resident object. The caller must Close it.
// When MaxOpenFiles is positive, verified immutable descriptors are shared
// across readers and retired by an LRU policy.
func (s *Store) OpenObject(namespace string, dg digest.Digest) (*Object, error) {
	if err := validateNamespace(namespace); err != nil {
		return nil, err
	}
	key := objectKey{namespace: namespace, digest: dg}
	s.mu.Lock()
	m := s.objects[key]
	if m == nil {
		s.mu.Unlock()
		s.misses.Add(1)
		return nil, ErrNotFound
	}
	m.pins++
	s.touchLocked(m)
	if cached := s.fds[key]; cached != nil {
		cached.refs++
		cached.last = s.cfg.Clock().UnixNano()
		size := m.size
		s.mu.Unlock()
		s.hits.Add(1)
		return &Object{file: cached.file, store: s, key: key, size: size, shared: true}, nil
	}
	path, size, needVerify := m.path, m.size, s.cfg.VerifyOnOpen && !m.verified
	s.mu.Unlock()

	f, err := os.Open(path)
	if err != nil {
		s.unpin(key)
		s.removeMetadata(key)
		s.misses.Add(1)
		return nil, ErrNotFound
	}
	info, err := f.Stat()
	if err != nil || info.Size() != size {
		_ = f.Close()
		s.unpin(key)
		s.invalidate(key)
		s.corruptions.Add(1)
		return nil, ErrCorrupt
	}
	if needVerify {
		actual, err := hashFile(f)
		if err != nil || actual != dg {
			_ = f.Close()
			s.unpin(key)
			s.invalidate(key)
			s.corruptions.Add(1)
			return nil, ErrCorrupt
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			_ = f.Close()
			s.unpin(key)
			return nil, err
		}
		s.mu.Lock()
		if current := s.objects[key]; current != nil {
			current.verified = true
		}
		s.mu.Unlock()
	}

	shared := false
	if s.cfg.MaxOpenFiles > 0 {
		s.mu.Lock()
		// Another reader may have installed the same descriptor while this
		// goroutine was opening/verifying it.
		if cached := s.fds[key]; cached != nil {
			cached.refs++
			cached.last = s.cfg.Clock().UnixNano()
			s.mu.Unlock()
			_ = f.Close()
			f = cached.file
			shared = true
		} else if s.objects[key] != nil {
			s.fds[key] = &fdEntry{file: f, refs: 1, last: s.cfg.Clock().UnixNano()}
			s.trimFDsLocked()
			s.mu.Unlock()
			shared = true
		} else {
			s.mu.Unlock()
			_ = f.Close()
			s.unpin(key)
			s.misses.Add(1)
			return nil, ErrNotFound
		}
	}
	s.hits.Add(1)
	return &Object{file: f, store: s, key: key, size: size, shared: shared}, nil
}

// Has reports whether an object is currently indexed as resident.
func (s *Store) Has(namespace string, dg digest.Digest) bool {
	key := objectKey{namespace: namespace, digest: dg}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.objects[key] != nil
}

// Delete removes an unpinned object. It returns false when absent or pinned.
func (s *Store) Delete(namespace string, dg digest.Digest) bool {
	key := objectKey{namespace: namespace, digest: dg}
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.objects[key]
	if m == nil || m.pins > 0 {
		return false
	}
	_ = os.Remove(m.path)
	s.deleteLocked(m)
	return true
}

// Snapshot returns cache and per-namespace byte totals.
func (s *Store) Snapshot() Stats {
	s.mu.Lock()
	ns := make(map[string]int64, len(s.nsTotals))
	for k, v := range s.nsTotals {
		ns[k] = v
	}
	stats := Stats{Objects: len(s.objects), OpenFiles: len(s.fds), Bytes: s.total, Namespaces: ns}
	s.mu.Unlock()
	stats.Hits = s.hits.Load()
	stats.Misses = s.misses.Load()
	stats.Puts = s.puts.Load()
	stats.Evictions = s.evictions.Load()
	stats.Corruptions = s.corruptions.Load()
	return stats
}

func (s *Store) ensureNamespace(namespace string) (string, error) {
	root := filepath.Join(s.cfg.Root, "namespaces", namespaceID(namespace))
	if err := os.MkdirAll(filepath.Join(root, "objects", "sha256"), 0o700); err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Join(root, "tmp"), 0o700); err != nil {
		return "", err
	}
	namePath := filepath.Join(root, "namespace.txt")
	if b, err := os.ReadFile(namePath); err == nil {
		if strings.TrimSpace(string(b)) != namespace {
			return "", errors.New("store: namespace hash collision or corrupt namespace metadata")
		}
		return root, nil
	}
	tmp, err := os.CreateTemp(root, ".namespace-*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	if _, err := io.WriteString(tmp, namespace+"\n"); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return "", err
	}
	if err := os.Rename(tmpName, namePath); err != nil {
		os.Remove(tmpName)
		if b, readErr := os.ReadFile(namePath); readErr == nil && strings.TrimSpace(string(b)) == namespace {
			return root, nil
		}
		return "", err
	}
	return root, nil
}

func (s *Store) objectPath(namespace string, dg digest.Digest) string {
	hexDigest := dg.String()
	return filepath.Join(s.cfg.Root, "namespaces", namespaceID(namespace), "objects", "sha256", hexDigest[:2], hexDigest)
}

func namespaceID(namespace string) string {
	sum := sha256.Sum256([]byte(namespace))
	return hex.EncodeToString(sum[:])
}

func validateNamespace(namespace string) error {
	if strings.TrimSpace(namespace) == "" {
		return errors.New("store: namespace is required")
	}
	if len(namespace) > 1024 {
		return errors.New("store: namespace is too long")
	}
	return nil
}

func (s *Store) namespaceLimit(namespace string) int64 {
	if s.cfg.NamespaceMaxBytes == nil {
		return 0
	}
	return s.cfg.NamespaceMaxBytes[namespace]
}

func (s *Store) touchLocked(m *metadata) {
	now := s.cfg.Clock().UnixNano()
	if now <= m.last {
		now = m.last + 1
	}
	if m.accesses > 0 {
		m.second = m.last
	}
	m.last = now
	m.accesses++
}

func (s *Store) evictToLimits(preferNamespace string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		overNS := ""
		if preferNamespace != "" {
			if limit := s.namespaceLimit(preferNamespace); limit > 0 && s.nsTotals[preferNamespace] > limit {
				overNS = preferNamespace
			}
		}
		if overNS == "" {
			for ns, bytes := range s.nsTotals {
				if limit := s.namespaceLimit(ns); limit > 0 && bytes > limit {
					overNS = ns
					break
				}
			}
		}
		overGlobal := s.cfg.MaxBytes > 0 && s.total > s.cfg.MaxBytes
		if overNS == "" && !overGlobal {
			return nil
		}
		victim := s.chooseVictimLocked(overNS)
		if victim == nil && overNS != "" && overGlobal {
			victim = s.chooseVictimLocked("")
		}
		if victim == nil {
			return ErrQuota
		}
		_ = os.Remove(victim.path)
		s.deleteLocked(victim)
		s.evictions.Add(1)
	}
}

// chooseVictimLocked implements LRU-2. One-hit objects are evicted before
// objects with two or more references; among established objects, the older
// second-most-recent reference loses first.
func (s *Store) chooseVictimLocked(namespace string) *metadata {
	var candidates []*metadata
	for _, m := range s.objects {
		if m.pins > 0 || (namespace != "" && m.key.namespace != namespace) {
			continue
		}
		candidates = append(candidates, m)
	}
	if len(candidates) == 0 {
		return nil
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		aEstablished := a.accesses >= 2
		bEstablished := b.accesses >= 2
		if aEstablished != bEstablished {
			return !aEstablished
		}
		aScore, bScore := a.last, b.last
		if aEstablished {
			aScore, bScore = a.second, b.second
		}
		if aScore != bScore {
			return aScore < bScore
		}
		return a.key.digest.String() < b.key.digest.String()
	})
	return candidates[0]
}

func (s *Store) deleteLocked(m *metadata) {
	if fd := s.fds[m.key]; fd != nil && fd.refs == 0 {
		_ = fd.file.Close()
		delete(s.fds, m.key)
	}
	delete(s.objects, m.key)
	s.total -= m.size
	s.nsTotals[m.key.namespace] -= m.size
	if s.nsTotals[m.key.namespace] == 0 {
		delete(s.nsTotals, m.key.namespace)
	}
}

// releaseShared releases one logical object pin while retaining the immutable
// descriptor for future reads when the configured LRU budget allows it.
func (s *Store) releaseShared(key objectKey) {
	s.mu.Lock()
	if fd := s.fds[key]; fd != nil {
		if fd.refs > 0 {
			fd.refs--
		}
		fd.last = s.cfg.Clock().UnixNano()
	}
	if m := s.objects[key]; m != nil && m.pins > 0 {
		m.pins--
	}
	s.trimFDsLocked()
	s.mu.Unlock()
	_ = s.evictToLimits(key.namespace)
}

func (s *Store) trimFDsLocked() {
	limit := s.cfg.MaxOpenFiles
	if limit <= 0 {
		for key, fd := range s.fds {
			if fd.refs == 0 {
				_ = fd.file.Close()
				delete(s.fds, key)
			}
		}
		return
	}
	for len(s.fds) > limit {
		var victimKey objectKey
		var victim *fdEntry
		for key, fd := range s.fds {
			if fd.refs != 0 {
				continue
			}
			if victim == nil || fd.last < victim.last {
				victimKey, victim = key, fd
			}
		}
		if victim == nil {
			return
		}
		_ = victim.file.Close()
		delete(s.fds, victimKey)
	}
}

// Close releases cached descriptors. Open Object handles must be closed first.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var first error
	for key, fd := range s.fds {
		if fd.refs != 0 {
			continue
		}
		if err := fd.file.Close(); err != nil && first == nil {
			first = err
		}
		delete(s.fds, key)
	}
	return first
}

func (s *Store) unpin(key objectKey) {
	s.mu.Lock()
	if m := s.objects[key]; m != nil && m.pins > 0 {
		m.pins--
	}
	s.mu.Unlock()
	_ = s.evictToLimits(key.namespace)
}

func (s *Store) removeMetadata(key objectKey) {
	s.mu.Lock()
	if m := s.objects[key]; m != nil && m.pins == 0 {
		s.deleteLocked(m)
	}
	s.mu.Unlock()
}

func (s *Store) invalidate(key objectKey) {
	s.mu.Lock()
	if m := s.objects[key]; m != nil {
		_ = os.Remove(m.path)
		if m.pins == 0 {
			s.deleteLocked(m)
		}
	}
	s.mu.Unlock()
}

func hashFile(f *os.File) (digest.Digest, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return digest.Digest{}, err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return digest.Digest{}, err
	}
	var out digest.Digest
	copy(out[:], h.Sum(nil))
	return out, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	default:
		return r.r.Read(p)
	}
}
