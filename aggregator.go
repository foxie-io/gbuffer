package gbuffer

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type Combiner[V any] func(old V, next V) V

func SumInt64(old, next int64) int64 { return old + next }

type AggregatorOption[K comparable, V any] func(*Aggregator[K, V])

func WithAggregatorPool[K comparable, V any](pool WorkerPool) AggregatorOption[K, V] {
	return func(a *Aggregator[K, V]) { a.pool = pool }
}

func WithAggregatorPriority[K comparable, V any](priority int) AggregatorOption[K, V] {
	return func(a *Aggregator[K, V]) { a.priority = priority }
}

func WithEventThreshold[K comparable, V any](n int) AggregatorOption[K, V] {
	return func(a *Aggregator[K, V]) {
		if n > 0 {
			a.eventThreshold = n
		}
	}
}

func WithKeyThreshold[K comparable, V any](n int) AggregatorOption[K, V] {
	return func(a *Aggregator[K, V]) {
		if n > 0 {
			a.keyThreshold = n
		}
	}
}

func WithAggregatorFlushInterval[K comparable, V any](d time.Duration) AggregatorOption[K, V] {
	return func(a *Aggregator[K, V]) { a.flushInterval = d }
}

type Aggregator[K comparable, V any] struct {
	mu             sync.Mutex
	sink           Sinker[map[K]V]
	combine        Combiner[V]
	pool           WorkerPool
	values         map[K]V
	events         int
	eventThreshold int
	keyThreshold   int
	priority       int
	closed         bool
	flushInterval  time.Duration
	stop           chan struct{}
	done           chan struct{}
}

func NewAggregator[K comparable, V any](sink Sinker[map[K]V], combine Combiner[V], opts ...AggregatorOption[K, V]) (*Aggregator[K, V], error) {
	if sink == nil || combine == nil {
		return nil, ErrInvalidConfig
	}
	a := &Aggregator[K, V]{sink: sink, combine: combine, values: make(map[K]V), eventThreshold: 100, keyThreshold: 1024, stop: make(chan struct{}), done: make(chan struct{})}
	for _, opt := range opts {
		opt(a)
	}
	if a.flushInterval > 0 {
		go a.flushLoop()
	} else {
		close(a.done)
	}
	return a, nil
}

func (a *Aggregator[K, V]) Add(ctx context.Context, key K, value V) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return ErrClosed
	}
	if _, ok := a.values[key]; !ok && len(a.values) >= a.keyThreshold {
		a.mu.Unlock()
		return ErrFull
	}
	a.values[key] = a.combine(a.values[key], value)
	a.events++
	shouldFlush := a.events >= a.eventThreshold || len(a.values) >= a.keyThreshold
	a.mu.Unlock()
	if shouldFlush {
		return a.Flush(ctx)
	}
	return nil
}

func (a *Aggregator[K, V]) Flush(ctx context.Context) error {
	payload, err := a.drain(ctx)
	if err != nil || len(payload) == 0 {
		return err
	}
	if a.pool == nil {
		if err := a.sink(ctx, payload); err != nil {
			return fmt.Errorf("flush aggregate: %w", err)
		}
		return nil
	}
	if err := a.pool.Submit(ctx, NewSinkJob(a.priority, payload, a.sink)); err != nil {
		return fmt.Errorf("submit aggregate job: %w", err)
	}
	return nil
}

func (a *Aggregator[K, V]) Close(ctx context.Context) error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return ErrClosed
	}
	a.closed = true
	if a.flushInterval > 0 {
		close(a.stop)
	}
	a.mu.Unlock()

	select {
	case <-a.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return a.Flush(ctx)
}

func (a *Aggregator[K, V]) drain(ctx context.Context) (map[K]V, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.values) == 0 {
		return nil, nil
	}
	payload := a.values
	a.values = make(map[K]V)
	a.events = 0
	return payload, nil
}

func (a *Aggregator[K, V]) flushLoop() {
	defer close(a.done)
	ticker := time.NewTicker(a.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-a.stop:
			return
		case <-ticker.C:
			_ = a.Flush(context.Background())
		}
	}
}
