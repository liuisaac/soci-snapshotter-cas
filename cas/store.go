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

// Store is a node-global, content-addressed cache of uncompressed chunk bytes
// with a two-tier lifecycle and no time-based eviction.
//
// Layout:
//
//	<root>/objects/sha256/<aa>/<digest>   one immutable file per chunk
//	<root>/tmp/                           publish scratch, emptied at Open
//	<root>/meta.db                        bbolt: object records and eviction order
//
// Lifecycle:
//
//   - A chunk referenced by at least one attached (mounted) layer is pinned.
//     Pinned chunks are never evicted. This is the same rule that governs
//     today's per-layer span cache directory, which is deleted when the layer
//     is closed.
//   - When the last referencing layer detaches the chunk becomes retained.
//     With MaxBytes == 0 it is deleted immediately (today's lifecycle,
//     exactly). With MaxBytes > 0 it stays until the store exceeds MaxBytes,
//     at which point Publish evicts retained chunks, synchronously, down to
//     LowWatermarkBytes.
//   - Eviction order is deterministic: probation (referenced by exactly one
//     layer attach, ever) before protected (two or more), and within a tier
//     oldest release first. It is a segmented LRU whose access event is a
//     layer attach, not a read: reads reach the store about once per mount
//     and are otherwise absorbed by the page cache, so they carry almost no
//     signal, whereas a second image wanting the chunk is exactly what the
//     cache exists to exploit.
//
// There is no collector goroutine and no TTL. Work happens at Open (tmp
// cleanup, pin reset, reconcile), Pin/Unpin, Publish (cap enforcement) and
// Prune (operator request).
//
// The store is an optimisation, never an authority: a missing or corrupt
// object is a miss and the caller falls back to spans.
type Store struct {
	cfg  StoreConfig
	db   *bolt.DB
	root string

	// mu serialises accounting (pin, unpin, publish bookkeeping, eviction).
	// Object reads never take it.
	mu       sync.Mutex
	total    int64 // bytes of present objects
	pinned   int64 // bytes of present objects with refs > 0
	nObjects int64
	closed   atomic.Bool

	// counters for metrics
	evictions     atomic.Int64
	evictedBytes  atomic.Int64
	publishes     atomic.Int64
	publishedByte atomic.Int64
	skippedFull   atomic.Int64

	now func() time.Time
}

// StoreConfig configures a Store.
type StoreConfig struct {
	// Root directory of the store. Created if absent.
	Root string
	// MaxBytes is the hard cap on bytes held. 0 means retain nothing: chunks
	// are deleted as soon as they are no longer pinned.
	MaxBytes int64
	// LowWatermarkBytes is the size eviction reduces the store to when the
	// cap is exceeded. 0 means 90 % of MaxBytes.
	LowWatermarkBytes int64
	// OnEvict, if set, is called with the size of every evicted object.
	OnEvict func(size int64)
}

var (
	bucketObjects = []byte("objects") // digest(32) -> record
	bucketVictims = []byte("victims") // tier(1) | released(8, BE) | digest(32) -> nil
	bucketLayers  = []byte("layers")  // layer key -> digests (32 each)
)

// record is the per-object metadata (32 bytes on disk).
type record struct {
	size     uint32
	refs     uint32 // attached layers referencing the chunk
	hits     uint32 // layer attaches that referenced the chunk, ever
	present  bool
	released int64 // unix nanos of last transition to refs == 0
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
	if cfg.MaxBytes > 0 && (cfg.LowWatermarkBytes == 0 || cfg.LowWatermarkBytes > cfg.MaxBytes) {
		cfg.LowWatermarkBytes = cfg.MaxBytes / 10 * 9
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
	s := &Store{cfg: cfg, db: db, root: cfg.Root, now: time.Now}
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
// attached by a previous daemon is released; records without a file and
// files without a record are fixed; totals are recomputed.
func (s *Store) reconcile() error {
	// stale publish scratch
	if ents, err := os.ReadDir(filepath.Join(s.root, "tmp")); err == nil {
		for _, e := range ents {
			os.Remove(filepath.Join(s.root, "tmp", e.Name()))
		}
	}
	var toDelete []string
	now := s.now().UnixNano()
	err := s.db.Update(func(tx *bolt.Tx) error {
		objs, vics, layers := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims), tx.Bucket(bucketLayers)
		// release every pin
		if err := layers.ForEach(func(k, v []byte) error { return layers.Delete(k) }); err != nil {
			return err
		}
		if err := vics.ForEach(func(k, v []byte) error { return vics.Delete(k) }); err != nil {
			return err
		}
		// pass 1: records
		known := make(map[[sha256.Size]byte]struct{})
		var total, n int64
		c := objs.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			r, ok := unmarshalRecord(v)
			if !ok || len(k) != sha256.Size {
				objs.Delete(k)
				continue
			}
			var d [sha256.Size]byte
			copy(d[:], k)
			if !r.present {
				objs.Delete(k)
				continue
			}
			st, err := os.Stat(s.pathRaw(k))
			if err != nil || st.Size() != int64(r.size) {
				if err == nil {
					toDelete = append(toDelete, s.pathRaw(k))
				}
				objs.Delete(k)
				continue
			}
			r.refs = 0
			if r.released == 0 {
				r.released = now
			}
			if s.cfg.MaxBytes == 0 {
				toDelete = append(toDelete, s.pathRaw(k))
				objs.Delete(k)
				continue
			}
			known[d] = struct{}{}
			if err := objs.Put(k, r.marshal()); err != nil {
				return err
			}
			if err := vics.Put(victimKey(r, k), nil); err != nil {
				return err
			}
			total += int64(r.size)
			n++
		}
		// pass 2: files without records
		root := filepath.Join(s.root, "objects", "sha256")
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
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
			if _, ok := known[key]; ok {
				return nil
			}
			if s.cfg.MaxBytes == 0 {
				toDelete = append(toDelete, p)
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return nil
			}
			r := record{size: uint32(info.Size()), hits: 1, present: true, released: info.ModTime().UnixNano()}
			if err := objs.Put(raw, r.marshal()); err != nil {
				return err
			}
			if err := vics.Put(victimKey(r, raw), nil); err != nil {
				return err
			}
			total += int64(r.size)
			n++
			return nil
		})
		if err != nil {
			return err
		}
		s.total, s.pinned, s.nObjects = total, 0, n
		return nil
	})
	if err != nil {
		return err
	}
	for _, p := range toDelete {
		os.Remove(p)
	}
	// Enforce the cap on whatever was retained by a previous configuration.
	if s.cfg.MaxBytes > 0 && s.total > s.cfg.MaxBytes {
		_, err = s.Prune(s.cfg.LowWatermarkBytes)
	}
	return err
}

// Close closes the metadata database. It deletes no content.
func (s *Store) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	return s.db.Close()
}

func (s *Store) pathRaw(d []byte) string {
	h := hex.EncodeToString(d)
	return filepath.Join(s.root, "objects", "sha256", h[:2], h)
}

// Path returns the on-disk path of a chunk (whether or not it exists).
func (s *Store) Path(d [sha256.Size]byte) string { return s.pathRaw(d[:]) }

// Open opens a resident chunk for reading. The caller owns the file. An open
// descriptor keeps the bytes readable even if the chunk is evicted meanwhile.
// A non-nil error means "miss"; callers must not distinguish further.
func (s *Store) Open(d [sha256.Size]byte) (*os.File, error) {
	return os.Open(s.Path(d))
}

// Has reports whether a chunk file is resident. It is a hint: only Open is
// race-free against eviction.
func (s *Store) Has(d [sha256.Size]byte) bool {
	_, err := os.Stat(s.Path(d))
	return err == nil
}

// Publish stores data under its digest. It verifies the digest, enforces the
// byte cap (evicting retained chunks if needed) and commits with an atomic
// rename. Publishing an already resident chunk is a no-op.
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

	s.mu.Lock()
	if s.cfg.MaxBytes > 0 && s.total+size > s.cfg.MaxBytes {
		target := s.cfg.LowWatermarkBytes
		if target > s.cfg.MaxBytes-size {
			target = s.cfg.MaxBytes - size
		}
		if err := s.evictLocked(target); err != nil {
			s.mu.Unlock()
			return err
		}
		if s.total+size > s.cfg.MaxBytes {
			s.mu.Unlock()
			s.skippedFull.Add(1)
			return ErrStoreFull
		}
	}
	s.mu.Unlock()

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
	dropUnwanted := false
	err = s.db.Update(func(tx *bolt.Tx) error {
		objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
		r, _ := unmarshalRecord(objs.Get(d[:]))
		if r.present {
			return nil // lost a race with another publisher; nothing to do
		}
		r.size = uint32(size)
		r.present = true
		if r.refs == 0 {
			if s.cfg.MaxBytes == 0 {
				// Nobody pins it and nothing is retained: do not keep it.
				dropUnwanted = true
				return objs.Delete(d[:])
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
	if err != nil || dropUnwanted {
		os.Remove(tmpName)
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

// Pin records that layerKey is attached and references digests. Pinned
// chunks are never evicted. Calling Pin again for the same key replaces the
// previous set.
func (s *Store) Pin(layerKey string, digests [][sha256.Size]byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var toDelete []string
	err := s.db.Update(func(tx *bolt.Tx) error {
		objs, vics, layers := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims), tx.Bucket(bucketLayers)
		if prev := layers.Get([]byte(layerKey)); prev != nil {
			del, err := s.unpinTx(tx, prev)
			if err != nil {
				return err
			}
			toDelete = append(toDelete, del...)
		}
		packed := make([]byte, 0, len(digests)*sha256.Size)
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
			r.hits++
			if err := objs.Put(d, r.marshal()); err != nil {
				return err
			}
			packed = append(packed, d...)
		}
		return layers.Put([]byte(layerKey), packed)
	})
	for _, p := range toDelete {
		os.Remove(p)
	}
	return err
}

// Unpin releases the references held by layerKey. Chunks whose reference
// count reaches zero become retained (MaxBytes > 0) or are deleted
// (MaxBytes == 0).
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
		if prev == nil {
			return nil
		}
		del, err := s.unpinTx(tx, prev)
		if err != nil {
			return err
		}
		toDelete = del
		return layers.Delete([]byte(layerKey))
	})
	for _, p := range toDelete {
		os.Remove(p)
	}
	return err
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
			if err := objs.Delete(d); err != nil {
				return nil, err
			}
			continue
		}
		s.pinned -= int64(r.size)
		if s.cfg.MaxBytes == 0 {
			toDelete = append(toDelete, s.pathRaw(d))
			s.total -= int64(r.size)
			s.nObjects--
			if err := objs.Delete(d); err != nil {
				return nil, err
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

// evictLocked deletes retained chunks in eviction order until the store
// holds at most target bytes or nothing evictable remains. Caller holds s.mu.
func (s *Store) evictLocked(target int64) error {
	if s.total <= target {
		return nil
	}
	var toDelete []string
	err := s.db.Update(func(tx *bolt.Tx) error {
		objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
		c := vics.Cursor()
		for k, _ := c.First(); k != nil && s.total > target; k, _ = c.Next() {
			d := k[9:]
			r, ok := unmarshalRecord(objs.Get(d))
			if err := vics.Delete(k); err != nil {
				return err
			}
			if !ok || !r.present || r.refs > 0 {
				continue
			}
			if err := objs.Delete(d); err != nil {
				return err
			}
			toDelete = append(toDelete, s.pathRaw(d))
			s.total -= int64(r.size)
			s.nObjects--
			s.evictions.Add(1)
			s.evictedBytes.Add(int64(r.size))
			if s.cfg.OnEvict != nil {
				s.cfg.OnEvict(int64(r.size))
			}
		}
		return nil
	})
	for _, p := range toDelete {
		os.Remove(p)
	}
	return err
}

// Prune evicts retained chunks until the store holds at most target bytes.
// It returns the number of bytes freed.
func (s *Store) Prune(target int64) (int64, error) {
	if s.closed.Load() {
		return 0, ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.total
	err := s.evictLocked(target)
	return before - s.total, err
}

// Delete removes a chunk regardless of tier. It is meant for corruption
// handling: a chunk that failed to read is dropped so it will be republished.
func (s *Store) Delete(d [sha256.Size]byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.db.Update(func(tx *bolt.Tx) error {
		objs, vics := tx.Bucket(bucketObjects), tx.Bucket(bucketVictims)
		r, ok := unmarshalRecord(objs.Get(d[:]))
		if !ok {
			return nil
		}
		if r.present {
			s.total -= int64(r.size)
			s.nObjects--
			if r.refs > 0 {
				s.pinned -= int64(r.size)
			} else {
				vics.Delete(victimKey(r, d[:]))
			}
		}
		if r.refs > 0 {
			r.present = false
			r.size = 0
			return objs.Put(d[:], r.marshal())
		}
		return objs.Delete(d[:])
	})
	os.Remove(s.Path(d))
	return err
}

// Stats is a point-in-time view of the store.
type Stats struct {
	TotalBytes     int64
	PinnedBytes    int64
	RetainedBytes  int64
	Objects        int64
	MaxBytes       int64
	Evictions      int64
	EvictedBytes   int64
	Publishes      int64
	PublishedBytes int64
	SkippedFull    int64
}

// Stats returns current totals and counters.
func (s *Store) Stats() Stats {
	s.mu.Lock()
	st := Stats{TotalBytes: s.total, PinnedBytes: s.pinned, RetainedBytes: s.total - s.pinned, Objects: s.nObjects, MaxBytes: s.cfg.MaxBytes}
	s.mu.Unlock()
	st.Evictions = s.evictions.Load()
	st.EvictedBytes = s.evictedBytes.Load()
	st.Publishes = s.publishes.Load()
	st.PublishedBytes = s.publishedByte.Load()
	st.SkippedFull = s.skippedFull.Load()
	return st
}

// Victim describes one retained chunk in eviction order.
type Victim struct {
	Digest   [sha256.Size]byte
	Size     uint32
	Hits     uint32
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
			v.Size, v.Hits, v.Released = r.size, r.hits, time.Unix(0, r.released)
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
