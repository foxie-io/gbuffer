# gbuffer

![gbuffer buffering pipeline](docs/gbuffer.svg)

`gbuffer` is a generic buffering design for batching, aggregating, and scheduling typed work through a shared worker pool.

```bash
go get github.com/foxie-io/gbuffer
```

The core is intentionally small:

```go
type Sinker[T any] func(context.Context, T) error
```

`T` is the flushed payload. For normal batching, `T` can be a slice. For aggregation, `T` can be a map.

```go
Sinker[[]Log]
Sinker[map[string]int64]
```

## Core Concepts

| Concept | Responsibility |
|---|---|
| `Sinker[T]` | Writes one flushed payload |
| `Batcher[T]` | Converts many `T` values into `[]T` payloads |
| `Aggregator[K,V]` | Converts many `(K,V)` inputs into `map[K]V` payloads |
| `Job` | Wraps a flushed payload so a pool can run it |
| `WorkerPool` | Schedules and runs jobs by priority |
| Memory store | Holds pending values and owns memory overflow behavior |

## Sinker

```go
type Sinker[T any] func(ctx context.Context, payload T) error
```

`Sinker` is a function type, not an interface. It writes the payload that is ready to flush.

Batch sink:

```go
writeLogs := Sinker[[]Log](func(ctx context.Context, logs []Log) error {
    return repo.InsertLogs(ctx, logs)
})
```

Aggregate sink:

```go
writeViews := Sinker[map[string]int64](func(ctx context.Context, views map[string]int64) error {
    return repo.IncrementVideoViews(ctx, views)
})
```

## Batcher

`Batcher[T]` accepts one value at a time and flushes slices.

```go
logs := NewBatcher[Log](
    writeLogs,
    WithBatchPool[Log](pool),
    WithBatchPriority[Log](10),
    WithBatchSize[Log](500),
    WithBatchFlushInterval[Log](time.Second),
)

err := logs.Add(ctx, log)
```

Flow:

```text
Log -> []Log -> SinkJob[[]Log] -> WorkerPool -> Sinker[[]Log]
```

Use `Batcher[T]` for logs, orders, audit events, analytics events, and other records that should be written in batches.

## Aggregator

`Aggregator[K,V]` accepts key/value updates and flushes a merged map.

```go
views := NewAggregator[string, int64](
    writeViews,
    SumInt64,
    WithAggregatorPool[string, int64](pool),
    WithAggregatorPriority[string, int64](5),
    WithEventThreshold(1000),
    WithKeyThreshold(500),
    WithAggregatorFlushInterval[string, int64](time.Second),
)

err := views.Add(ctx, videoID, int64(1))
```

Flow:

```text
videoID + 1 -> map[videoID]count -> SinkJob[map[string]int64] -> WorkerPool -> Sinker[map[string]int64]
```

Use `Aggregator[K,V]` for counters and coalescing workloads, such as video views, likes, impressions, metric increments, or inventory deltas.

## Worker Pool

The worker pool is not generic. This allows different typed buffers to share one scheduler.

```go
type Job interface {
    Priority() int
    Run(context.Context) error
}

type WorkerPool interface {
    Submit(context.Context, Job) error
    Close(context.Context) error
}
```

Typed work is wrapped into a non-generic job.

```go
type SinkJob[T any] struct {
    priority int
    payload  T
    sink     Sinker[T]
}

func (j SinkJob[T]) Priority() int {
    return j.priority
}

func (j SinkJob[T]) Run(ctx context.Context) error {
    return j.sink(ctx, j.payload)
}
```

This supports one shared pool for many types:

```go
pool := NewPriorityWorkerPool(
    WithWorkers(8),
    WithQueueSize(10000),
)

logs := NewBatcher[Log](writeLogs, WithBatchPool[Log](pool), WithBatchPriority[Log](10))
orders := NewBatcher[Order](writeOrders, WithBatchPool[Order](pool), WithBatchPriority[Order](1))
views := NewAggregator[string, int64](writeViews, SumInt64, WithAggregatorPool[string, int64](pool), WithAggregatorPriority[string, int64](5))
```

## Memory And Overflow

Memory is a bounded pending store. Overflow belongs to memory because overflow only happens when a bounded store cannot accept more data.

Memory should own policies such as:

- Return `ErrFull`
- Drop overflow
- Block until space is available
- Spill overflow to Redis, Kafka, or disk

Flush policy belongs to `Batcher` or `Aggregator`, because only they know how to convert pending data into a flushed payload.

```text
Memory overflow policy: what happens when memory is full
Batcher flush policy: when []T becomes a job
Aggregator flush policy: when map[K]V becomes a job
```

## Shutdown

Buffers should expose explicit shutdown methods.

```go
Flush(context.Context) error
Close(context.Context) error
```

`Close` should:

- Stop accepting new values
- Flush pending memory
- Submit remaining jobs
- Wait for submitted jobs or return when the context expires
- Return `ErrClosed` for future `Add` calls

## Design Rule

Keep responsibilities separate:

```text
Batcher / Aggregator = shape and flush data
Memory / Redis / Kafka = hold pending data
WorkerPool = schedule jobs
Overflow = bounded store behavior
Middleware = optional behavior around add or sink
```

More detailed extension design lives in `docs/`:

- `docs/benchmarks.md`
- `docs/middleware.md`
- `docs/overflow.md`
- `docs/errors.md`
- `docs/safety.md`
- `docs/external-scaling.md`

Runnable examples live in `examples/`:

- `examples/batcher`
- `examples/aggregator`
- `examples/shared_pool`
- `examples/middleware`
- `examples/close_flush`
- `examples/redis`
- `examples/kafka`
- `examples/split`

## Status

The core `Sinker`, `Batcher`, `Aggregator`, and `WorkerPool` design is implemented. Redis, Kafka, spill stores, and durable external scaling are documented as extension patterns.

## Contributing

Contributions are welcome. See `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, and `SECURITY.md`.

This project is licensed under the MIT License. See `LICENSE`.
