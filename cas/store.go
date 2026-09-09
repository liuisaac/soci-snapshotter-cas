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
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Retention selects the boundary at which chunks stop being kept.
type Retention int

const (
	// RetentionMount deletes a chunk as soon as no mounted layer references
	// it. This is exactly the lifecycle of today's per-layer span cache
	// directory, plus deduplication across concurrently mounted layers.
	RetentionMount Retention = iota
	// RetentionSnapshot keeps a chunk as long as any snapshot on the node
	// references a layer whose index references the chunk, and deletes it
	// when containerd removes the last such snapshot (Forget). That is the
	// boundary containerd itself uses for image content and that kubelet
	// image GC drives. The retained (unmounted) tier is additionally bounded
	// by MaxBytes.
	RetentionSnapshot
)

func (r Retention) String() string {
	if r == RetentionSnapshot {
		return "snapshot"
	}
	return "mount"
}

// Store is a node-global, content-addressed cache of uncompressed chunk bytes
// with a two-tier lifecycle and no time-based eviction.
//
// Layout:
//
//	<root>/objects/sha256/<aa>/<digest>   one immutable file per chunk
//	<root>/tmp/                           publish scratch, emptied at Open
//	<root>/meta.db                        bbolt: object records, layers, eviction order
//
// Lifecycle:
//
//   - A chunk referenced by at least one attached (mounted) layer is pinned.
//     Pinned chunks are never evicted. Pinned bytes are bounded by what is
//     mounted, exactly as the span cache is today.
//   - When the last referencing layer detaches the chunk becomes retained
//     (RetentionSnapshot) or is deleted (RetentionMount). Retained bytes are
//     capped by MaxBytes: crossing the cap evicts synchronously, in a
//     deterministic order, down to LowWatermarkBytes.
//   - When containerd removes the last snapshot whose layer references a
//     chunk (Forget), the chunk is deleted regardless of the cap.
//
// Eviction order among retained chunks: probation (referenced by exactly one
// distinct layer digest, ever) before protected (two or more); within a tier
// oldest release first. The access event is a layer attach, not a read:
// reads reach the store about once per mount and are otherwise absorbed by
// the page cache, whereas a second layer wanting the chunk is exactly the
// signal the cache exists to exploit.
//
// There is no collector goroutine and no TTL. The store is an optimisation,
// never an authority: a missing or corrupt object is a miss.
type Store struct {
	cfg  StoreConfig
	db   *bolt.DB
	root string

	// mu serialises accounting (pin, unpin, forget, publish bookkeeping,
	// eviction). Object reads never take it.
	mu       sync.Mutex
	total    int64 // bytes of present objects
	pinned   int64 // bytes of present objects with refs > 0
	nObjects int64
	nLayers  int64
	closed   atomic.Bool

	fdMu    sync.Mutex
	fdCache map[[sha256.Size]byte]*fdEntry
	fdLRU   *list.List

	evictions     atomic.Int64
	evictedBytes  atomic.Int64
	publishes     atomic.Int64
	publishedByte atomic.Int64
	skippedFull   atomic.Int64
	forgotten     atomic.Int64

	now func() time.Time
}

// StoreConfig configures a Store.
type StoreConfig struct {
	// Root directory of the store. Created if absent.
	Root string
	// Retention selects the lifecycle boundary (see Retention).
	Retention Retention
	// MaxBytes caps the retained (unpinned) tier under RetentionSnapshot.
	// Pinned bytes are not counted against it. Required (> 0) for
	// RetentionSnapshot; ignored for RetentionMount.
	MaxBytes int64
	// LowWatermarkBytes is the size the retained tier is reduced to when
	// MaxBytes is exceeded. 0 means 90 % of MaxBytes.
	LowWatermarkBytes int64
	// MaxOpenFiles bounds the descriptor cache used by Open. 0 means 128.
	MaxOpenFiles int
	// OnEvict, if set, is called with the size of every evicted object.
	OnEvict func(size int64)
	// OnFull, if set, is called when a publish is refused for lack of room.
	OnFull func()
}

var (
	bucketObjects = []byte("objects") // digest(32) -> record
	bucketVictims = []byte("victims") // tier(1) | released(8, BE) | digest(32) -> nil
	bucketLayers  = []byte("layers")  // layer key -> state(1) | digests (32 each)
)

const (
	layerAttached = byte(1)
	layerDetached = byte(0)
)

// record is the per-object metadata (32 bytes on disk).
type record struct {
	size     uint32
	refs     uint32 // attached layers referencing the chunk
	hits     uint32 // distinct layers that ever referenced the chunk
	present  bool
	released int64  // unix nanos of last transition to refs == 0
	known    uint32 // layers (attached or not, still on the node) referencing the chunk
}

const (
	recordSize    = 32
	tierProbation = byte(0)
	tierProtected = byte(1)
)

func (r record) marshal() []byte {
	b := make([]byte, recordSize)
	le := binary.LittleEndian
	le.PutUint32(b[0:], r.size)
	le.PutUint32(b[4:], r.refs)
	le.PutUint32(b[8:], r.hits)
	if r.present {
		le.PutUint32(b[12:], 1)
	}
	le.PutUint64(b[16:], uint64(r.released))
	le.PutUint32(b[24:], r.known)
	return b
}

func unmarshalRecord(b []byte) (record, bool) {
	if len(b) < recordSize {
		return record{}, false
	}
	le := binary.LittleEndian
	return record{
		size:     le.Uint32(b[0:]),
		refs:     le.Uint32(b[4:]),
		hits:     le.Uint32(b[8:]),
		present:  le.Uint32(b[12:]) == 1,
		released: int64(le.Uint64(b[16:])),
		known:    le.Uint32(b[24:]),
	}, true
}

func (r record) tier() byte {
	if r.hits >= 2 {
		return tierProtected
	}
	return tierProbation
}

func victimKey(r record, d []byte) []byte {
	k := make([]byte, 1+8+sha256.Size)
	k[0] = r.tier()
	binary.BigEndian.PutUint64(k[1:], uint64(r.released))
	copy(k[9:], d)
	return k
}

// OpenStore opens or creates a store.
func OpenStore(cfg StoreConfig) (*Store, error) {
	if cfg.Root == "" {
		return nil, errors.New("cas: store root is required")
	}
	if cfg.MaxBytes < 0 || cfg.LowWatermarkBytes < 0 {
		return nil, errors.New("cas: negative store size")
	}
	if cfg.Retention == RetentionSnapshot && cfg.MaxBytes == 0 {
		return nil, errors.New("cas: snapshot retention requires max_bytes > 0")
	}
	if cfg.MaxBytes > 0 && (cfg.LowWatermarkBytes == 0 || cfg.LowWatermarkBytes > cfg.MaxBytes) {
		cfg.LowWatermarkBytes = cfg.MaxBytes / 10 * 9
	}
	if cfg.MaxOpenFiles <= 0 {
		cfg.MaxOpenFiles = 128
	}
	for _, d := range []string{filepath.Join(cfg.Root, "objects", "sha256"), filepath.Join(cfg.Root, "tmp")} {
		if err := os.MkdirAll(d, 0700); err != nil {
			return nil, err
		}
	}
	db, err := bolt.Open(filepath.Join(cfg.Root, "meta.db"), 0600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("cas: open meta.db: %w", err)
	}
	s := &Store{cfg: cfg, db: db, root: cfg.Root, now: time.Now, fdCache: make(map[[sha256.Size]byte]*fdEntry), fdLRU: list.New()}
	if err := s.db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketObjects, bucketVictims, bucketLayers} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		db.Close()
		return nil, err
	}
	if err := s.reconcile(); err != nil {
		db.Close()
		return nil, fmt.Errorf("cas: reconcile: %w", err)
	}
	return s, nil
}

// reconcile runs at Open. Pins are process state, so every layer recorded as
// attached by a previous daemon is detached; records without a file, files
// without a record and chunks no layer knows are removed; totals are
// recomputed; the cap is enforced.
func (s *Store) reconcile() error {
	if ents, err := os.ReadDir(filepath.Join(s.root, "tmp")); err == nil {
		for _, e := range ents {
			os.Remove(filepath.Join(s.root, "tmp", e.Name()))
		}
	}
	var toDelete []string
	now := s.now().UnixNano()
	err := s.db.Update(func(tx *bolt.Tx) error {
		// bbolt forbids modifying a bucket while iterating it: collect, then apply.
		if err := tx.DeleteBucket(bucketVictims); err != nil {
			return err
		}
		vics, err := tx.CreateBucket(bucketVictims)
		if err != nil {
			return err
		}
		objs, layers := tx.Bucket(bucketObjects), tx.Bucket(bucketLayers)

		// recompute known from the layers bucket, detaching everything
		known := make(map[[sha256.Size]byte]uint32)
		var nLayers int64
		type kv struct{ k, v []byte }
		var layerPuts []kv
		var layerDels [][]byte
		c := layers.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if len(v) < 1 {
				layerDels = append(layerDels, append([]byte{}, k...))
				continue
			}
			if v[0] == layerAttached {
				layerPuts = append(layerPuts, kv{append([]byte{}, k...), append([]byte{layerDetached}, v[1:]...)})
			}
			nLayers++
			for i := 1; i+sha256.Size <= len(v); i += sha256.Size {
				var d [sha256.Size]byte
				copy(d[:], v[i:i+sha256.Size])
				known[d]++
			}
		}
		for _, k := range layerDels {
			if err := layers.Delete(k); err != nil {
				return err
			}
		}
		for _, p := range layerPuts {
			if err := layers.Put(p.k, p.v); err != nil {
				return err
			}
		}

		var total, n int64
		seen := make(map[[sha256.Size]byte]struct{})
		var objDels [][]byte
		var objPuts []kv
		var vicPuts [][]byte
		oc := objs.Cursor()
		for k, v := oc.First(); k != nil; k, v = oc.Next() {
			key := append([]byte{}, k...)
			r, ok := unmarshalRecord(v)
			if !ok || len(k) != sha256.Size {
				objDels = append(objDels, key)
				continue
			}
			var d [sha256.Size]byte
			copy(d[:], k)
			r.refs = 0
			r.known = known[d]
			if r.known == 0 || s.cfg.Retention == RetentionMount {
				if r.present {
					toDelete = append(toDelete, s.pathRaw(k))
				}
				objDels = append(objDels, key)
				continue
			}
			if !r.present {
				objPuts = append(objPuts, kv{key, r.marshal()})
				continue
			}
			st, err := os.Stat(s.pathRaw(k))
			if err != nil || st.Size() != int64(r.size) {
				if err == nil {
					toDelete = append(toDelete, s.pathRaw(k))
				}
				r.present = false
				r.size = 0
				objPuts = append(objPuts, kv{key, r.marshal()})
				continue
			}
			if r.released == 0 {
				r.released = now
			}
			seen[d] = struct{}{}
			objPuts = append(objPuts, kv{key, r.marshal()})
			vicPuts = append(vicPuts, victimKey(r, key))
			total += int64(r.size)
			n++
		}
		for _, k := range objDels {
			if err := objs.Delete(k); err != nil {
				return err
			}
		}
		for _, p := range objPuts {
			if err := objs.Put(p.k, p.v); err != nil {
				return err
			}
		}
		for _, k := range vicPuts {
			if err := vics.Put(k, nil); err != nil {
				return err
			}
		}
		// files without a live record are orphans
		root := filepath.Join(s.root, "objects", "sha256")
		err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			raw, err := hex.DecodeString(d.Name())
			if err != nil || len(raw) != sha256.Size {
				toDelete = append(toDelete, p)
				return nil
			}
			var key [sha256.Size]byte
			copy(key[:], raw)
			if _, ok := seen[key]; !ok {
				toDelete = append(toDelete, p)
			}
			return nil
		})
		if err != nil {
			return err
		}
		s.total, s.pinned, s.nObjects, s.nLayers = total, 0, n, nLayers
		return nil
	})
	if err != nil {
		return err
	}
	for _, p := range toDelete {
		os.Remove(p)
	}
	if s.cfg.MaxBytes > 0 && s.total > s.cfg.MaxBytes {
		_, err = s.Prune(s.cfg.LowWatermarkBytes)
	}
	return err
}

// Close closes the metadata database and cached descriptors. It deletes no
// content.
func (s *Store) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	s.fdMu.Lock()
	for _, e := range s.fdCache {
		e.f.Close()
	}
	s.fdCache = map[[sha256.Size]byte]*fdEntry{}
	s.fdLRU.Init()
	s.fdMu.Unlock()
	return s.db.Close()
}

func (s *Store) pathRaw(d []byte) string {
	h := hex.EncodeToString(d)
	return filepath.Join(s.root, "objects", "sha256", h[:2], h)
}

// Path returns the on-disk path of a chunk (whether or not it exists).
func (s *Store) Path(d [sha256.Size]byte) string { return s.pathRaw(d[:]) }

// ---- descriptor cache ----

type fdEntry struct {
	d    [sha256.Size]byte
	f    *os.File
	refs int
	el   *list.Element
}

// Handle is a shared read handle on a resident chunk. Close returns it to the
// descriptor cache; the underlying file stays open while any handle exists
// and while the entry remains in the cache, so an evicted chunk stays
// readable to in-flight readers (POSIX unlink semantics).
type Handle struct {
	s *Store
	e *fdEntry
}

// ReadAt reads from the chunk.
func (h *Handle) ReadAt(p []byte, off int64) (int, error) { return h.e.f.ReadAt(p, off) }

// Close releases the handle.
func (h *Handle) Close() error {
	s := h.s
	s.fdMu.Lock()
	h.e.refs--
	s.trimFDsLocked()
	s.fdMu.Unlock()
	return nil
}

func (s *Store) trimFDsLocked() {
	for s.fdLRU.Len() > s.cfg.MaxOpenFiles {
		el := s.fdLRU.Back()
		found := false
		for el != nil {
			e := el.Value.(*fdEntry)
			if e.refs == 0 {
				s.fdLRU.Remove(el)
				delete(s.fdCache, e.d)
				e.f.Close()
				found = true
				break
			}
			el = el.Prev()
		}
		if !found {
			return
		}
	}
}

func (s *Store) dropFD(d [sha256.Size]byte) {
	s.fdMu.Lock()
	if e, ok := s.fdCache[d]; ok {
		s.fdLRU.Remove(e.el)
		delete(s.fdCache, d)
		if e.refs == 0 {
			e.f.Close()
		} else {
			// in use: the last Close will not find it in the cache; close then
			e.el = nil
		}
	}
	s.fdMu.Unlock()
}

// Open returns a read handle on a resident chunk. A non-nil error means
// "miss"; callers must not distinguish further.
func (s *Store) Open(d [sha256.Size]byte) (*Handle, error) {
	s.fdMu.Lock()
	if e, ok := s.fdCache[d]; ok {
		e.refs++
		s.fdLRU.MoveToFront(e.el)
		s.fdMu.Unlock()
		return &Handle{s: s, e: e}, nil
	}
	s.fdMu.Unlock()
	f, err := os.Open(s.Path(d))
	if err != nil {
		return nil, err
	}
	s.fdMu.Lock()
	if e, ok := s.fdCache[d]; ok { // raced with another opener
		f.Close()
		e.refs++
		s.fdLRU.MoveToFront(e.el)
		s.fdMu.Unlock()
		return &Handle{s: s, e: e}, nil
	}
	e := &fdEntry{d: d, f: f, refs: 1}
	e.el = s.fdLRU.PushFront(e)
	s.fdCache[d] = e
	s.trimFDsLocked()
	s.fdMu.Unlock()
	return &Handle{s: s, e: e}, nil
}

// Has reports whether a chunk file is resident. It is a hint: only Open is
// race-free against eviction, but pinned chunks cannot be evicted, so for an
// attached layer the hint is reliable.
func (s *Store) Has(d [sha256.Size]byte) bool {
	s.fdMu.Lock()
	_, ok := s.fdCache[d]
	s.fdMu.Unlock()
	if ok {
		return true
	}
	_, err := os.Stat(s.Path(d))
	return err == nil
}

// Publish stores data under its digest. It verifies the digest, enforces
// the retained-tier cap if the chunk is not pinned, and commits with an
// atomic rename. Publishing an already resident chunk is a no-op.
func (s *Store) Publish(d [sha256.Size]byte, data []byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	if sha256.Sum256(data) != d {
		return ErrDigestMismatch
	}
	if s.Has(d) {
		return nil
	}
	size := int64(len(data))

	final := s.Path(d)
	if err := os.MkdirAll(filepath.Dir(final), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Join(s.root, "tmp"), "publish-*")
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

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		os.Remove(tmpName)
		return ErrClosed
	}
	drop := false
	full := false
	err = s.db.Update(func(tx *bolt.Tx) error {
		objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
		r, _ := unmarshalRecord(objs.Get(d[:]))
		if r.present {
			return nil // lost a race with another publisher
		}
		r.size = uint32(size)
		r.present = true
		if r.refs == 0 {
			// Nobody mounted wants it. Keep it only if a snapshot on the node
			// references it and the retained tier has room.
			if s.cfg.Retention == RetentionMount || r.known == 0 {
				drop = true
				if r.known == 0 {
					return objs.Delete(d[:])
				}
				r.present, r.size = false, 0
				return objs.Put(d[:], r.marshal())
			}
			if s.total-s.pinned+size > s.cfg.MaxBytes {
				if err := s.evictTx(tx, s.cfg.LowWatermarkBytes-size); err != nil {
					return err
				}
				if s.total-s.pinned+size > s.cfg.MaxBytes {
					full = true
					r.present, r.size = false, 0
					return objs.Put(d[:], r.marshal())
				}
			}
			r.released = s.now().UnixNano()
			if err := vics.Put(victimKey(r, d[:]), nil); err != nil {
				return err
			}
		}
		if err := objs.Put(d[:], r.marshal()); err != nil {
			return err
		}
		s.total += size
		s.nObjects++
		if r.refs > 0 {
			s.pinned += size
		}
		return nil
	})
	if err != nil || drop || full {
		os.Remove(tmpName)
		if full {
			s.skippedFull.Add(1)
			if s.cfg.OnFull != nil {
				s.cfg.OnFull()
			}
			return ErrStoreFull
		}
		return err
	}
	if err := os.Rename(tmpName, final); err != nil {
		os.Remove(tmpName)
		return err
	}
	s.publishes.Add(1)
	s.publishedByte.Add(size)
	return nil
}

// Pin records that the layer identified by layerKey (its digest) is
// attached and references digests. Pinned chunks are never evicted. A layer
// key seen for the first time counts as a hit for each chunk; re-attaching
// a known layer does not.
func (s *Store) Pin(layerKey string, digests [][sha256.Size]byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var toDelete []string
	err := s.db.Update(func(tx *bolt.Tx) error {
		objs, vics, layers := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims), tx.Bucket(bucketLayers)
		packed := make([]byte, 1, 1+len(digests)*sha256.Size)
		packed[0] = layerAttached
		for i := range digests {
			packed = append(packed, digests[i][:]...)
		}
		prev := layers.Get([]byte(layerKey))
		isNew := prev == nil
		if prev != nil {
			if prev[0] == layerAttached {
				if len(prev) == len(packed) && string(prev[1:]) == string(packed[1:]) {
					return nil // already attached with the same set
				}
				del, err := s.unpinTx(tx, prev[1:])
				if err != nil {
					return err
				}
				toDelete = append(toDelete, del...)
			}
			if len(prev) != len(packed) || string(prev[1:]) != string(packed[1:]) {
				// same layer key, different chunk set (rebuilt with another
				// profile): forget the old set and treat as new
				del, err := s.forgetTx(tx, prev[1:])
				if err != nil {
					return err
				}
				toDelete = append(toDelete, del...)
				isNew = true
			}
		}
		if isNew {
			s.nLayers++
		}
		for i := range digests {
			d := digests[i][:]
			r, _ := unmarshalRecord(objs.Get(d))
			if r.refs == 0 && r.present {
				if err := vics.Delete(victimKey(r, d)); err != nil {
					return err
				}
				s.pinned += int64(r.size)
			}
			r.refs++
			if isNew {
				r.hits++
				r.known++
			}
			if err := objs.Put(d, r.marshal()); err != nil {
				return err
			}
		}
		return layers.Put([]byte(layerKey), packed)
	})
	for _, p := range toDelete {
		os.Remove(p)
	}
	return err
}

// Unpin releases the references held by layerKey. Chunks whose reference
// count reaches zero are retained (RetentionSnapshot, subject to MaxBytes)
// or deleted (RetentionMount). The layer stays known until Forget.
func (s *Store) Unpin(layerKey string) error {
	if s.closed.Load() {
		return ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var toDelete []string
	err := s.db.Update(func(tx *bolt.Tx) error {
		layers := tx.Bucket(bucketLayers)
		prev := layers.Get([]byte(layerKey))
		if prev == nil || prev[0] != layerAttached {
			return nil
		}
		del, err := s.unpinTx(tx, prev[1:])
		if err != nil {
			return err
		}
		toDelete = del
		nv := append([]byte{layerDetached}, prev[1:]...)
		if err := layers.Put([]byte(layerKey), nv); err != nil {
			return err
		}
		if s.cfg.MaxBytes > 0 && s.total-s.pinned > s.cfg.MaxBytes {
			return s.evictTx(tx, s.cfg.LowWatermarkBytes)
		}
		return nil
	})
	for _, p := range toDelete {
		os.Remove(p)
	}
	return err
}

// Forget records that containerd removed the snapshot of layerKey. Chunks
// no remaining layer references are deleted immediately.
func (s *Store) Forget(layerKey string) error {
	if s.closed.Load() {
		return ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var toDelete []string
	err := s.db.Update(func(tx *bolt.Tx) error {
		layers := tx.Bucket(bucketLayers)
		prev := layers.Get([]byte(layerKey))
		if prev == nil {
			return nil
		}
		if prev[0] == layerAttached {
			del, err := s.unpinTx(tx, prev[1:])
			if err != nil {
				return err
			}
			toDelete = append(toDelete, del...)
		}
		del, err := s.forgetTx(tx, prev[1:])
		if err != nil {
			return err
		}
		toDelete = append(toDelete, del...)
		s.nLayers--
		s.forgotten.Add(1)
		return layers.Delete([]byte(layerKey))
	})
	for _, p := range toDelete {
		os.Remove(p)
	}
	return err
}

// deleteObjectTx removes an object's file (deferred) and accounting. Caller
// holds s.mu. The record is kept (present=false) if it is still referenced.
func (s *Store) deleteObjectTx(tx *bolt.Tx, d []byte, r record) (path string, err error) {
	objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
	if r.present {
		path = s.pathRaw(d)
		s.total -= int64(r.size)
		s.nObjects--
		if r.refs > 0 {
			s.pinned -= int64(r.size)
		} else {
			vics.Delete(victimKey(r, d))
		}
		var key [sha256.Size]byte
		copy(key[:], d)
		s.dropFD(key)
	}
	if r.refs == 0 && r.known == 0 {
		return path, objs.Delete(d)
	}
	r.present, r.size = false, 0
	return path, objs.Put(d, r.marshal())
}

// unpinTx decrements refs for a packed digest list. Caller holds s.mu.
func (s *Store) unpinTx(tx *bolt.Tx, packed []byte) (toDelete []string, err error) {
	objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
	now := s.now().UnixNano()
	for i := 0; i+sha256.Size <= len(packed); i += sha256.Size {
		d := packed[i : i+sha256.Size]
		r, ok := unmarshalRecord(objs.Get(d))
		if !ok {
			continue
		}
		if r.refs > 0 {
			r.refs--
		}
		if r.refs > 0 {
			if err := objs.Put(d, r.marshal()); err != nil {
				return nil, err
			}
			continue
		}
		if !r.present {
			if r.known == 0 {
				if err := objs.Delete(d); err != nil {
					return nil, err
				}
			} else if err := objs.Put(d, r.marshal()); err != nil {
				return nil, err
			}
			continue
		}
		// refs is now 0: the chunk leaves the pinned tier
		s.pinned -= int64(r.size)
		if s.cfg.Retention == RetentionMount || r.known == 0 {
			p, err := s.deleteObjectTx(tx, d, r)
			if err != nil {
				return nil, err
			}
			if p != "" {
				toDelete = append(toDelete, p)
			}
			continue
		}
		r.released = now
		if err := objs.Put(d, r.marshal()); err != nil {
			return nil, err
		}
		if err := vics.Put(victimKey(r, d), nil); err != nil {
			return nil, err
		}
	}
	return toDelete, nil
}

// forgetTx decrements known for a packed digest list and deletes what no
// layer references any more. Caller holds s.mu.
func (s *Store) forgetTx(tx *bolt.Tx, packed []byte) (toDelete []string, err error) {
	objs := tx.Bucket(bucketObjects)
	for i := 0; i+sha256.Size <= len(packed); i += sha256.Size {
		d := packed[i : i+sha256.Size]
		r, ok := unmarshalRecord(objs.Get(d))
		if !ok {
			continue
		}
		if r.known > 0 {
			r.known--
		}
		if r.known == 0 && r.refs == 0 {
			p, err := s.deleteObjectTx(tx, d, r)
			if err != nil {
				return nil, err
			}
			if p != "" {
				toDelete = append(toDelete, p)
			}
			continue
		}
		if err := objs.Put(d, r.marshal()); err != nil {
			return nil, err
		}
	}
	return toDelete, nil
}

// evictTx deletes retained chunks in eviction order until the retained tier
// holds at most target bytes or nothing evictable remains. Caller holds s.mu.
func (s *Store) evictTx(tx *bolt.Tx, target int64) error {
	objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
	// Deleting while a bbolt cursor is open skips entries, so select first.
	type victim struct {
		key []byte
		d   []byte
		r   record
	}
	var chosen []victim
	retained := s.total - s.pinned
	c := vics.Cursor()
	for k, _ := c.First(); k != nil && retained > target; k, _ = c.Next() {
		d := append([]byte{}, k[9:]...)
		r, ok := unmarshalRecord(objs.Get(d))
		v := victim{key: append([]byte{}, k...), d: d, r: r}
		if !ok || !r.present || r.refs > 0 {
			v.r.present = false // stale entry: drop the key only
			chosen = append(chosen, v)
			continue
		}
		chosen = append(chosen, v)
		retained -= int64(r.size)
	}
	var paths []string
	for _, v := range chosen {
		if !v.r.present {
			if err := vics.Delete(v.key); err != nil {
				return err
			}
			continue
		}
		p, err := s.deleteObjectTx(tx, v.d, v.r)
		if err != nil {
			return err
		}
		if p != "" {
			paths = append(paths, p)
		}
		s.evictions.Add(1)
		s.evictedBytes.Add(int64(v.r.size))
		if s.cfg.OnEvict != nil {
			s.cfg.OnEvict(int64(v.r.size))
		}
	}
	tx.OnCommit(func() {
		for _, p := range paths {
			os.Remove(p)
		}
	})
	return nil
}

// Prune evicts retained chunks until the retained tier holds at most target
// bytes. It returns the number of bytes freed.
func (s *Store) Prune(target int64) (int64, error) {
	if s.closed.Load() {
		return 0, ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.total
	err := s.db.Update(func(tx *bolt.Tx) error { return s.evictTx(tx, target) })
	return before - s.total, err
}

// Delete removes a chunk's bytes regardless of tier. It is meant for
// corruption handling: a chunk that failed to read is dropped so it will be
// republished; its references stay recorded.
func (s *Store) Delete(d [sha256.Size]byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.db.Update(func(tx *bolt.Tx) error {
		objs := tx.Bucket(bucketObjects)
		r, ok := unmarshalRecord(objs.Get(d[:]))
		if !ok {
			return nil
		}
		_, err := s.deleteObjectTx(tx, d[:], r)
		return err
	})
	os.Remove(s.Path(d))
	return err
}

// Stats is a point-in-time view of the store.
type Stats struct {
	Retention      Retention
	TotalBytes     int64
	PinnedBytes    int64
	RetainedBytes  int64
	Objects        int64
	KnownLayers    int64
	MaxBytes       int64
	Evictions      int64
	EvictedBytes   int64
	Publishes      int64
	PublishedBytes int64
	SkippedFull    int64
	Forgotten      int64
	OpenFiles      int
}

// Stats returns current totals and counters.
func (s *Store) Stats() Stats {
	s.mu.Lock()
	st := Stats{Retention: s.cfg.Retention, TotalBytes: s.total, PinnedBytes: s.pinned, RetainedBytes: s.total - s.pinned, Objects: s.nObjects, KnownLayers: s.nLayers, MaxBytes: s.cfg.MaxBytes}
	s.mu.Unlock()
	st.Evictions = s.evictions.Load()
	st.EvictedBytes = s.evictedBytes.Load()
	st.Publishes = s.publishes.Load()
	st.PublishedBytes = s.publishedByte.Load()
	st.SkippedFull = s.skippedFull.Load()
	st.Forgotten = s.forgotten.Load()
	s.fdMu.Lock()
	st.OpenFiles = s.fdLRU.Len()
	s.fdMu.Unlock()
	return st
}

// Victim describes one retained chunk in eviction order.
type Victim struct {
	Digest   [sha256.Size]byte
	Size     uint32
	Hits     uint32
	Known    uint32
	Released time.Time
}

// Victims returns the first n retained chunks in eviction order, for
// operators asking "what goes next?".
func (s *Store) Victims(n int) ([]Victim, error) {
	var out []Victim
	err := s.db.View(func(tx *bolt.Tx) error {
		objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
		c := vics.Cursor()
		for k, _ := c.First(); k != nil && len(out) < n; k, _ = c.Next() {
			r, ok := unmarshalRecord(objs.Get(k[9:]))
			if !ok {
				continue
			}
			var v Victim
			copy(v.Digest[:], k[9:])
			v.Size, v.Hits, v.Known, v.Released = r.size, r.hits, r.known, time.Unix(0, r.released)
			out = append(out, v)
		}
		return nil
	})
	return out, err
}

// DigestFromHex parses a lower-case hex SHA-256.
func DigestFromHex(h string) ([sha256.Size]byte, error) {
	var d [sha256.Size]byte
	b, err := hex.DecodeString(h)
	if err != nil || len(b) != sha256.Size {
		return d, fmt.Errorf("cas: bad hex digest %q", h)
	}
	copy(d[:], b)
	return d, nil
}
