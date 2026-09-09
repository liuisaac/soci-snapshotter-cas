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
	"sync"
	"sync/atomic"
)

// Publisher moves chunk writes off the read path. It is a bounded queue
// (by bytes) drained by a few workers; when the queue is full the chunk is
// simply not cached this time (the caller counts a drop). Duplicate digests
// already queued are coalesced.
type Publisher struct {
	store    *Store
	maxBytes int64

	mu       sync.Mutex
	cond     *sync.Cond
	queue    []job
	queued   int64
	inflight map[[sha256.Size]byte]struct{}
	closed   bool
	wg       sync.WaitGroup

	dropped   atomic.Int64
	published atomic.Int64
	failed    atomic.Int64
}

type job struct {
	digest [sha256.Size]byte
	data   []byte
	done   func(error)
}

// NewPublisher starts workers draining into store. maxQueuedBytes bounds the
// bytes held in the queue; workers <= 0 means one worker.
func NewPublisher(store *Store, workers int, maxQueuedBytes int64) *Publisher {
	if workers <= 0 {
		workers = 1
	}
	if maxQueuedBytes <= 0 {
		maxQueuedBytes = 64 * MiB
	}
	p := &Publisher{store: store, maxBytes: maxQueuedBytes, inflight: make(map[[sha256.Size]byte]struct{})}
	p.cond = sync.NewCond(&p.mu)
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

// Submit queues data for publication under digest. data must not be
// modified by the caller afterwards; the publisher owns it. done, if
// non-nil, is called with the publish result (nil for success or for a
// coalesced duplicate).
func (p *Publisher) Submit(digest [sha256.Size]byte, data []byte, done func(error)) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}
	if _, dup := p.inflight[digest]; dup {
		if done != nil {
			done(nil)
		}
		return nil
	}
	if p.queued+int64(len(data)) > p.maxBytes && len(p.queue) > 0 {
		p.dropped.Add(1)
		return ErrQueueFull
	}
	p.inflight[digest] = struct{}{}
	p.queue = append(p.queue, job{digest: digest, data: data, done: done})
	p.queued += int64(len(data))
	p.cond.Signal()
	return nil
}

func (p *Publisher) worker() {
	defer p.wg.Done()
	for {
		p.mu.Lock()
		for len(p.queue) == 0 && !p.closed {
			p.cond.Wait()
		}
		if len(p.queue) == 0 && p.closed {
			p.mu.Unlock()
			return
		}
		j := p.queue[0]
		p.queue[0] = job{}
		p.queue = p.queue[1:]
		p.queued -= int64(len(j.data))
		p.mu.Unlock()

		err := p.store.Publish(j.digest, j.data)
		if err != nil {
			p.failed.Add(1)
		} else {
			p.published.Add(1)
		}
		p.mu.Lock()
		delete(p.inflight, j.digest)
		p.mu.Unlock()
		if j.done != nil {
			j.done(err)
		}
	}
}

// Close stops accepting work, drains what is queued, and waits for workers.
func (p *Publisher) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.cond.Broadcast()
	p.mu.Unlock()
	p.wg.Wait()
}

// PublisherStats are counters for metrics.
type PublisherStats struct {
	Queued, QueuedBytes, Dropped, Published, Failed int64
}

// Stats returns current counters.
func (p *Publisher) Stats() PublisherStats {
	p.mu.Lock()
	st := PublisherStats{Queued: int64(len(p.queue)), QueuedBytes: p.queued}
	p.mu.Unlock()
	st.Dropped, st.Published, st.Failed = p.dropped.Load(), p.published.Load(), p.failed.Load()
	return st
}
