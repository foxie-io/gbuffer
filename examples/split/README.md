# Split And Spill Example

Split means routing work to different paths based on capacity, priority, workload, or durability needs.

## Memory First, Spill Overflow

Use memory for the fast path and Redis/Kafka/disk only when memory is full.

```text
Add(value)
  -> memory.Add(value)
  -> if ok, done
  -> if ErrFull, spill.Add(value)
```

```go
type SplitAdd[T any] struct {
    memory interface {
        Add(context.Context, T) error
    }
    spill interface {
        Add(context.Context, T) error
    }
}

func (s SplitAdd[T]) Add(ctx context.Context, value T) error {
    err := s.memory.Add(ctx, value)
    if err == nil {
        return nil
    }
    if errors.Is(err, gbuffer.ErrFull) {
        return s.spill.Add(ctx, value)
    }
    return err
}
```

## Split By Workload

Use different buffers for different workload guarantees.

```go
logs := NewMemoryOnlyLogs()
views := NewMemoryAggregator()
orders := NewRedisDurableOrders()

_ = logs.Add(ctx, log)
_ = views.Add(ctx, videoID, 1)
_ = orders.Add(ctx, order)
```

## Split By Priority

Use separate buffers with different priority values but the same shared pool.

```go
pool := gbuffer.NewPriorityWorkerPool(gbuffer.WithWorkers(8))

logs, _ := gbuffer.NewBatcher[Log](
    writeLogs,
    gbuffer.WithBatchPool[Log](pool),
    gbuffer.WithBatchPriority[Log](10),
)

orders, _ := gbuffer.NewBatcher[Order](
    writeOrders,
    gbuffer.WithBatchPool[Order](pool),
    gbuffer.WithBatchPriority[Order](1),
)
```

## Split By Aggregation

Use `Batcher[T]` for records and `Aggregator[K,V]` for counters.

```text
Log       -> Batcher[Log]              -> Sinker[[]Log]
VideoView -> Aggregator[string,int64]  -> Sinker[map[string]int64]
```

## Shutdown Split

On graceful shutdown, try normal flush first. If flush cannot finish safely, spill remaining memory to durable storage.

```text
Close(ctx)
  -> stop Add
  -> try Flush
  -> if timeout/failure, spill pending data
```

This is useful for logs, audit events, and counters where memory is preferred during normal traffic but data loss during deploys should be reduced.

## Recover Spilled Data

When overflow spills to Redis, Kafka, disk, or a database table, a recovery loop should bring spilled data back into the normal buffer later.

Flow:

```text
normal Add
  -> memory full
  -> spill durable
  -> return nil if spill succeeds

recovery loop
  -> read spilled item
  -> add back to memory buffer
  -> flush/process through normal sink
  -> ack/delete spilled item only after success
```

The recovery loop should run on an interval or as a background consumer.

```go
func RecoverLoop[T any](ctx context.Context, interval time.Duration, spilled SpilledStore[T], buffer interface {
    Add(context.Context, T) error
    Flush(context.Context) error
}) error {
    ticker := time.NewTicker(interval)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        case <-ticker.C:
            if err := recoverOnce(ctx, spilled, buffer); err != nil {
                return err
            }
        }
    }
}
```

One recovery pass:

```go
func recoverOnce[T any](ctx context.Context, spilled SpilledStore[T], buffer interface {
    Add(context.Context, T) error
    Flush(context.Context) error
}) error {
    entries, err := spilled.Claim(ctx, 100)
    if err != nil {
        return fmt.Errorf("claim spilled entries: %w", err)
    }

    for _, entry := range entries {
        if err := buffer.Add(ctx, entry.Value); err != nil {
            if errors.Is(err, gbuffer.ErrFull) {
                return nil
            }
            return fmt.Errorf("re-add spilled entry: %w", err)
        }

        if err := buffer.Flush(ctx); err != nil {
            return fmt.Errorf("flush recovered entry: %w", err)
        }

        if err := spilled.Ack(ctx, entry.ID); err != nil {
            return fmt.Errorf("ack spilled entry: %w", err)
        }
    }

    return nil
}
```

Store abstraction:

```go
type SpilledEntry[T any] struct {
    ID    string
    Value T
}

type SpilledStore[T any] interface {
    Add(context.Context, T) error
    Claim(context.Context, int) ([]SpilledEntry[T], error)
    Ack(context.Context, string) error
}
```

Important rule:

```text
Do not ack/delete spilled data until the normal buffer path succeeds.
```

For Redis Streams, `Claim` maps to `XREADGROUP` or `XAUTOCLAIM`, and `Ack` maps to `XACK`.

For Kafka, `Claim` maps to fetching records, and `Ack` maps to committing offsets.

For disk/database spill, `Claim` should use leases or row locks so multiple app instances do not recover the same item at the same time.

## Recover Aggregated Counters

For aggregators, spill raw increments rather than the current aggregate map when possible.

```text
Add(videoID, 1)
  -> aggregate memory full
  -> spill raw increment {videoID, 1}

recovery loop
  -> claim raw increments
  -> add back to Aggregator[string,int64]
  -> flush aggregate
  -> ack raw increments after flush succeeds
```

Example recovery pass:

```go
func recoverViews(ctx context.Context, spilled SpilledStore[ViewIncrement], views *gbuffer.Aggregator[string, int64]) error {
    entries, err := spilled.Claim(ctx, 1000)
    if err != nil {
        return fmt.Errorf("claim view increments: %w", err)
    }

    for _, entry := range entries {
        if err := views.Add(ctx, entry.Value.VideoID, entry.Value.Delta); err != nil {
            if errors.Is(err, gbuffer.ErrFull) {
                return nil
            }
            return fmt.Errorf("recover view increment: %w", err)
        }
    }

    if err := views.Flush(ctx); err != nil {
        return fmt.Errorf("flush recovered views: %w", err)
    }

    for _, entry := range entries {
        if err := spilled.Ack(ctx, entry.ID); err != nil {
            return fmt.Errorf("ack view increment: %w", err)
        }
    }

    return nil
}
```

This preserves the normal aggregation path and avoids duplicating DB update logic.

## Recovery Safety Rules

- Recovery must respect context cancellation.
- Recovery should stop when memory is full and retry later.
- Recovery should ack only after successful processing.
- Recovery should be idempotent because crashes can happen between sink success and ack.
- Recovery should use leases, claims, or consumer-group ownership in multi-instance deployments.
- Recovery should expose metrics for claimed, recovered, failed, requeued, and acked entries.
