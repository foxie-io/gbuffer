package gbuffer

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type BatcherOption[T any] func(*Batcher[T])

func WithBatchPool[T any](pool WorkerPool) BatcherOption[T] {
	return func(b *Batcher[T]) { b.pool = pool }
}

func WithBatchPriority[T any](priority int) BatcherOption[T] {
	return func(b *Batcher[T]) { b.priority = priority }
}

func WithBatchSize[T any](size int) BatcherOption[T] {
	return func(b *Batcher[T]) {
		if size > 0 {
			b.batchSize = size
		}
	}
}

// WithBatchMaxPending caps how many undrained items may sit in the internal
// batch; Add returns ErrFull beyond it. Note: if maxPending < batchSize and no
// flush interval is configured, Add will report ErrFull before a size-based
// flush can trigger — pair such configs with WithBatchFlushInterval.
func WithBatchMaxPending[T any](n int) BatcherOption[T] {
	return func(b *Batcher[T]) {
		if n > 0 {
			b.maxPending = n
		}
	}
}

func WithBatchFlushInterval[T any](d time.Duration) BatcherOption[T] {
	return func(b *Batcher[T]) { b.flushInterval = d }
}

// WithBatchOnError installs a callback invoked for errors that occur outside
// of explicit Flush calls (the periodic flush loop). A nil callback drops
// errors. The callback runs on the flush loop goroutine: it must not call
// Close or Flush on the same Batcher, or it will deadlock.
func WithBatchOnError[T any](onError func(error)) BatcherOption[T] {
	return func(b *Batcher[T]) { b.onError = onError }
}

func WithBatchSinkMiddleware[T any](middleware ...Middleware[[]T]) BatcherOption[T] {
	return func(b *Batcher[T]) { b.sink = Use(b.sink, middleware...) }
}

type Batcher[T any] struct {
	mu            sync.Mutex
	sink          Sinker[[]T]
	pool          WorkerPool
	batch         []T
	batchSize     int
	maxPending    int
	priority      int
	closed        bool
	flushInterval time.Duration
	onError       func(error)
	stop          chan struct{}
	done          chan struct{}
	inFlight      sync.WaitGroup
	flushGate     sync.Mutex
}

func NewBatcher[T any](sink Sinker[[]T], opts ...BatcherOption[T]) (*Batcher[T], error) {
	if sink == nil {
		return nil, ErrInvalidConfig
	}
	b := &Batcher[T]{sink: sink, batchSize: 100, maxPending: 1024, stop: make(chan struct{}), done: make(chan struct{})}
	for _, opt := range opts {
		opt(b)
	}
	b.batch = make([]T, 0, b.batchSize)
	if b.flushInterval > 0 {
		go b.flushLoop()
	} else {
		close(b.done)
	}
	return b, nil
}

func (b *Batcher[T]) Add(ctx context.Context, value T) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	if len(b.batch) >= b.maxPending {
		b.mu.Unlock()
		return ErrFull
	}
	b.batch = append(b.batch, value)
	shouldFlush := len(b.batch) >= b.batchSize
	b.mu.Unlock()
	if shouldFlush {
		return b.Flush(ctx)
	}
	return nil
}

func (b *Batcher[T]) Flush(ctx context.Context) error {
	b.flushGate.Lock()
	defer b.flushGate.Unlock()
	payload, err := b.drain(ctx)
	if err != nil || len(payload) == 0 {
		return err
	}
	return b.run(ctx, payload)
}

// Close stops accepting items, waits for the periodic flush loop to exit,
// performs a final flush, and then waits for all pooled flushes submitted
// before Close started to finish running. If ctx is cancelled during the
// final flush or the wait, ctx.Err() is returned.
func (b *Batcher[T]) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	b.closed = true
	if b.flushInterval > 0 {
		close(b.stop)
	}
	b.mu.Unlock()

	select {
	case <-b.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	flushErr := b.Flush(ctx)

	b.flushGate.Lock()
	defer b.flushGate.Unlock()
	flushed := make(chan struct{})
	go func() {
		b.inFlight.Wait()
		close(flushed)
	}()
	select {
	case <-flushed:
		return flushErr
	case <-ctx.Done():
		return fmt.Errorf("wait pending flushes: %w", ctx.Err())
	}
}

func (b *Batcher[T]) drain(ctx context.Context) ([]T, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.batch) == 0 {
		return nil, nil
	}
	payload := b.batch
	b.batch = make([]T, 0, b.batchSize)
	return payload, nil
}

func (b *Batcher[T]) run(ctx context.Context, payload []T) error {
	if b.pool == nil {
		if err := b.sink(ctx, payload); err != nil {
			return fmt.Errorf("flush batch: %w", err)
		}
		return nil
	}
	b.inFlight.Add(1)
	job := trackedSinkJob[[]T]{job: NewSinkJob(b.priority, payload, b.sink), wg: &b.inFlight}
	if err := b.pool.Submit(ctx, job); err != nil {
		b.inFlight.Done()
		return fmt.Errorf("submit batch job: %w", err)
	}
	return nil
}

type trackedSinkJob[T any] struct {
	job SinkJob[T]
	wg  *sync.WaitGroup
}

func (j trackedSinkJob[T]) Priority() int { return j.job.Priority() }

func (j trackedSinkJob[T]) Run(ctx context.Context) error {
	defer j.wg.Done()
	return j.job.Run(ctx)
}

func (b *Batcher[T]) flushLoop() {
	defer close(b.done)
	ticker := time.NewTicker(b.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-ticker.C:
			if err := b.Flush(context.Background()); err != nil && b.onError != nil {
				b.onError(err)
			}
		}
	}
}
