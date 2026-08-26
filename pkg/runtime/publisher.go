package runtime

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"

	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/digest"
	"github.com/liuisaac/soci-snapshotter-cas/semanticcas/pkg/store"
)

// PublisherConfig bounds asynchronous cache publication. A saturated queue is
// intentionally lossy: the application read remains correct and fast, while a
// later access can repopulate the object.
type PublisherConfig struct {
	Workers        int
	QueueDepth     int
	MaxQueuedBytes int64
}

// PublisherStats are monotonic except QueuedBytes and Pending.
type PublisherStats struct {
	Submitted   uint64
	Published   uint64
	Dropped     uint64
	Failed      uint64
	QueuedBytes int64
	Pending     int
}

type publishKey struct {
	namespace string
	digest    digest.Digest
}

type publishTask struct {
	key  publishKey
	data []byte
}

// Publisher moves digest verification and filesystem publication off the
// foreground read path. Duplicate in-flight objects are suppressed.
type Publisher struct {
	store *store.Store
	q     chan publishTask
	wg    sync.WaitGroup

	mu          sync.Mutex
	closed      bool
	pending     map[publishKey]struct{}
	queuedBytes int64
	maxBytes    int64

	submitted atomic.Uint64
	published atomic.Uint64
	dropped   atomic.Uint64
	failed    atomic.Uint64
}

func NewPublisher(st *store.Store, cfg PublisherConfig) *Publisher {
	if st == nil {
		return nil
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 2
	}
	if cfg.QueueDepth <= 0 {
		cfg.QueueDepth = 32
	}
	if cfg.MaxQueuedBytes <= 0 {
		cfg.MaxQueuedBytes = 64 << 20
	}
	p := &Publisher{
		store:    st,
		q:        make(chan publishTask, cfg.QueueDepth),
		pending:  make(map[publishKey]struct{}),
		maxBytes: cfg.MaxQueuedBytes,
	}
	p.wg.Add(cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		go p.worker()
	}
	return p
}

// Submit copies data and queues publication without waiting for disk I/O. It
// returns false when the object is resident, already pending, the queue is
// saturated, or the publisher is closing.
func (p *Publisher) Submit(namespace string, dg digest.Digest, data []byte) bool {
	if p == nil || len(data) == 0 || p.store.Has(namespace, dg) {
		return false
	}
	key := publishKey{namespace: namespace, digest: dg}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return false
	}
	if _, exists := p.pending[key]; exists {
		p.mu.Unlock()
		return false
	}
	if p.maxBytes > 0 && p.queuedBytes+int64(len(data)) > p.maxBytes {
		p.dropped.Add(1)
		p.mu.Unlock()
		return false
	}
	// Reserve queue capacity before copying. Holding the lock through the
	// non-blocking send makes Close race-free without a recover path.
	copyData := append([]byte(nil), data...)
	task := publishTask{key: key, data: copyData}
	select {
	case p.q <- task:
		p.pending[key] = struct{}{}
		p.queuedBytes += int64(len(copyData))
		p.submitted.Add(1)
		p.mu.Unlock()
		return true
	default:
		p.dropped.Add(1)
		p.mu.Unlock()
		return false
	}
}

func (p *Publisher) worker() {
	defer p.wg.Done()
	for task := range p.q {
		err := p.store.Put(context.Background(), task.key.namespace, task.key.digest, bytes.NewReader(task.data), int64(len(task.data)))
		if err == nil {
			p.published.Add(1)
		} else {
			p.failed.Add(1)
		}
		p.mu.Lock()
		delete(p.pending, task.key)
		p.queuedBytes -= int64(len(task.data))
		p.mu.Unlock()
	}
}

// Close drains accepted tasks and waits for all publisher workers.
func (p *Publisher) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.q)
	}
	p.mu.Unlock()
	p.wg.Wait()
	return nil
}

func (p *Publisher) Snapshot() PublisherStats {
	if p == nil {
		return PublisherStats{}
	}
	p.mu.Lock()
	queued, pending := p.queuedBytes, len(p.pending)
	p.mu.Unlock()
	return PublisherStats{
		Submitted: p.submitted.Load(), Published: p.published.Load(),
		Dropped: p.dropped.Load(), Failed: p.failed.Load(),
		QueuedBytes: queued, Pending: pending,
	}
}
