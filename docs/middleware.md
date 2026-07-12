# Middleware Design

Middleware is optional behavior around adding values or writing flushed payloads.

The core package should keep middleware separate from `WorkerPool`. The shared pool only sees `Job`; it should not know about `Log`, `Order`, `map[string]int64`, Redis, Kafka, retry, or metrics.

## Two Middleware Layers

Use separate middleware for input and output.

| Layer | Type | Runs |
|---|---|---|
| Add middleware | Before data enters a batcher or aggregator | Per input value |
| Sink middleware | Before flushed payload is written | Per flushed payload |

## Add Middleware

Add middleware wraps ingestion.

```go
type AddFunc[T any] func(context.Context, T) error
type AddMiddleware[T any] func(AddFunc[T]) AddFunc[T]
```

Use add middleware for item-level behavior:

- Validate input
- Skip before or after a time
- Skip by feature flag
- Deduplicate by idempotency key
- Sample high-volume data
- Assign or override priority
- Reject invalid tenant or user input

Example:

```go
logs := NewBatcher[Log](
    writeLogs,
    UseAdd(
        SkipBefore[Log](startAt),
        Dedupe[Log](logKey),
        Validate[Log](validateLog),
    ),
)
```

For aggregators, add middleware may need a different shape because input has a key and value.

```go
type AggregateAddFunc[K comparable, V any] func(context.Context, K, V) error
type AggregateAddMiddleware[K comparable, V any] func(AggregateAddFunc[K,V]) AggregateAddFunc[K,V]
```

## Sink Middleware

Sink middleware wraps flushed payload writes.

```go
type Middleware[T any] func(Sinker[T]) Sinker[T]
```

Use sink middleware for payload-level behavior:

- Retry
- Metrics
- Tracing
- Structured logging
- Panic recovery
- Circuit breaker
- Dead-letter writes
- Compression or encryption
- Redis or Kafka durability/interceptors

Batch sink middleware uses a slice payload:

```go
UseSink(
    Retry[[]Log](retryPolicy),
    Metrics[[]Log]("logs"),
)
```

Aggregate sink middleware uses a map payload:

```go
UseSink(
    Retry[map[string]int64](retryPolicy),
    Metrics[map[string]int64]("video_views"),
)
```

## Ordering

Middleware order should be predictable.

```go
UseSink(A, B, C)
```

The first middleware should see the payload first.

```text
A -> B -> C -> sink
```

## Skipping

Skipping is usually add middleware, not sink middleware.

If an input should not enter memory, skip it before batching or aggregation.

```go
UseAdd(
    SkipBefore[Event](startAt),
    SkipAfter[Event](stopAt),
)
```

Skipping should return `nil` when the value was intentionally skipped. Return an error only when the middleware cannot safely decide.

## Redis And Kafka

Redis and Kafka should not be core worker-pool concepts.

They can appear in two places:

- As bounded store overflow targets
- As sink middleware or durable interceptors

Use overflow when memory is full:

```text
Add -> memory full -> spill to Redis
```

Use sink middleware when flushed payloads need durable handoff or transport behavior:

```text
Job -> Redis/Kafka middleware -> final sink
```

For strong durability, prefer durable-before-ack behavior:

```text
Add returns nil only after the value is persisted
```

## Error Handling

Middleware should preserve inspectable errors for common cases:

- `ErrFull`
- `ErrClosed`
- `ErrDropped`
- `ErrRejected`
- `context.Canceled`
- `context.DeadlineExceeded`

Retry middleware must respect context cancellation between attempts.
