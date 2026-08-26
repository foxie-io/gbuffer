package gbuffer

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sync"
)

type Job interface {
	Priority() int
	Run(context.Context) error
}

type WorkerPool interface {
	Submit(context.Context, Job) error
	Close(context.Context) error
}

type SinkJob[T any] struct {
	priority int
	payload  T
	sink     Sinker[T]
}

func NewSinkJob[T any](priority int, payload T, sink Sinker[T]) SinkJob[T] {
	return SinkJob[T]{priority: priority, payload: payload, sink: sink}
}

func (j SinkJob[T]) Priority() int { return j.priority }

func (j SinkJob[T]) Run(ctx context.Context) error {
	if j.sink == nil {
		return ErrInvalidConfig
	}
	return j.sink(ctx, j.payload)
}

type PoolOption func(*PriorityWorkerPool)

func WithWorkers(n int) PoolOption {
	return func(p *PriorityWorkerPool) {
		if n > 0 {
			p.workers = n
		}
	}
}

func WithQueueSize(n int) PoolOption {
	return func(p *PriorityWorkerPool) {
		if n > 0 {
			p.queueSize = n
		}
	}
}

type PriorityWorkerPool struct {
	mu        sync.Mutex
	cond      *sync.Cond
	closed    bool
	workers   int
	queueSize int
	seq       int64
	queue     jobHeap
	wg        sync.WaitGroup
	jobErrs   []error
}

func NewPriorityWorkerPool(opts ...PoolOption) *PriorityWorkerPool {
	p := &PriorityWorkerPool{workers: 1, queueSize: 1024}
	p.cond = sync.NewCond(&p.mu)
	for _, opt := range opts {
		opt(p)
	}
	for range p.workers {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

// Submit enqueues a job as long as ctx is still live at enqueue time and the
// queue is not full. The ctx is not propagated into job execution: jobs always
// run with context.Background.
func (p *PriorityWorkerPool) Submit(ctx context.Context, job Job) error {
	if job == nil {
		return ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}
	if len(p.queue) >= p.queueSize {
		return ErrFull
	}
	heap.Push(&p.queue, queuedJob{job: job, seq: p.seq})
	p.seq++
	p.cond.Signal()
	return nil
}

// Close stops accepting new jobs and waits for queued and running jobs to
// finish, returning every collected job error joined into one error (errors.Join).
// If ctx is cancelled first, it returns ctx.Err() while workers keep draining.
func (p *PriorityWorkerPool) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.cond.Broadcast()
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		p.mu.Lock()
		err := errors.Join(p.jobErrs...)
		p.mu.Unlock()
		return err
	}
}

func (p *PriorityWorkerPool) worker() {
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
		item := heap.Pop(&p.queue).(queuedJob)
		p.mu.Unlock()

		if err := item.job.Run(context.Background()); err != nil {
			p.mu.Lock()
			p.jobErrs = append(p.jobErrs, fmt.Errorf("run job: %w", err))
			p.mu.Unlock()
		}
	}
}

type queuedJob struct {
	job Job
	seq int64
}

type jobHeap []queuedJob

func (h jobHeap) Len() int { return len(h) }
func (h jobHeap) Less(i, j int) bool {
	if h[i].job.Priority() == h[j].job.Priority() {
		return h[i].seq < h[j].seq
	}
	return h[i].job.Priority() > h[j].job.Priority()
}
func (h jobHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *jobHeap) Push(x any)   { *h = append(*h, x.(queuedJob)) }
func (h *jobHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
