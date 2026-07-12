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
	stop          chan struct{}
	done          chan struct{}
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
	payload, err := b.drain(ctx)
	if err != nil || len(payload) == 0 {
		return err
	}
	return b.run(ctx, payload)
}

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
	return b.Flush(ctx)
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
	if err := b.pool.Submit(ctx, NewSinkJob(b.priority, payload, b.sink)); err != nil {
		return fmt.Errorf("submit batch job: %w", err)
	}
	return nil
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
			_ = b.Flush(context.Background())
		}
	}
}
