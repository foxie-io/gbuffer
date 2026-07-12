# Safety Design

Safety means preventing data races, goroutine leaks, accidental data mutation, unclear shutdown, and silent data loss.

The core API should stay small, but the implementation should follow these constraints.

## Ownership

Each component should own one concern.

| Component | Owns |
|---|---|
| `Batcher[T]` | pending batch shape and flush decisions |
| `Aggregator[K,V]` | pending aggregate map and merge decisions |
| Memory store | bounded in-memory storage and overflow behavior |
| `WorkerPool` | job queue, priority scheduling, worker lifecycle |
| `Sinker[T]` | final payload write |

Avoid shared mutable state across these components unless protected by a mutex or owned by a single goroutine.

## Concurrency Safety

Public methods should be safe to call concurrently unless explicitly documented otherwise.

Expected concurrent methods:

- `Add`
- `Flush`
- `Close`
- `WorkerPool.Submit`

State transitions should be explicit:

```text
running -> closing -> closed
```

After closing starts, `Add` should return `ErrClosed`.

## Goroutine Lifecycle

Every goroutine must have:

- A clear owner
- A context or stop signal
- A way to be waited on during `Close`
- A defined error path

Avoid fire-and-forget goroutines in core components.

Worker goroutines belong to `WorkerPool`. Timer or flush goroutines belong to `Batcher` or `Aggregator`.

## Context Rules

All public operations should accept `context.Context` as the first parameter.

```go
Add(ctx, value)
Flush(ctx)
Close(ctx)
Submit(ctx, job)
```

Do not store context in structs. Store configuration, not request lifecycle.

Use the context passed to the operation currently being performed.

Shutdown may use `context.WithoutCancel` only when intentionally finishing already-accepted data after the caller's request was cancelled. This should be used carefully and documented.

## Defensive Copies

When a batch or aggregate payload is submitted to a job, it should no longer share mutable backing storage with the live buffer.

Batcher should copy or rotate slices before submission:

```text
pending []T -> payload []T -> reset pending with different backing storage
```

Aggregator should copy or swap maps before submission:

```text
pending map[K]V -> payload map[K]V -> replace pending with new map
```

This prevents later `Add` calls from mutating a job that is already queued.

## Slice And Map Safety

Do not expose internal slices or maps directly.

If stats or snapshots are exposed, return copies.

Maps must not be read and written concurrently without synchronization. Aggregator implementations should protect maps with a mutex or use single-goroutine ownership.

## Channel Safety

If channels are used internally:

- The sender owns channel close
- Receivers should not close channels they do not own
- Sends and receives in long-running goroutines should select on `ctx.Done()`
- Channel capacity should be bounded and configurable

Do not use nil channels as control flow unless the pattern is documented and tested.

## Timer Safety

For flush loops, avoid repeated `time.After` in hot loops.

Use `time.NewTimer` or `time.NewTicker` and stop them during shutdown.

If a timer is stopped after firing, drain it correctly before reuse.

## Priority Safety

Strict priority can starve low-priority jobs.

The default scheduler should avoid starvation with one of:

- Priority aging
- Weighted priority
- Per-priority fairness quota

Strict priority may still exist as an explicit option for users who want it.

## Data Loss Safety

Make data-loss behavior visible in configuration.

Examples:

```go
WithOverflowError()
WithOverflowDrop()
WithOverflowSpill(store)
WithDurableBeforeAck(store)
WithShutdownOverflow(store)
```

Avoid hidden drops. If drops are silent, the option name should make that clear.

## Panic Safety

Core code should not panic for expected runtime conditions such as full queues, closed buffers, sink failures, bad input, Redis errors, or context cancellation.

Panic recovery can be provided as sink middleware, especially around user-provided `Sinker` functions.

## Nil Safety

Constructors should validate required dependencies.

Examples of invalid configuration:

- nil sink
- nil pool when pool is required
- nil combiner for aggregator
- non-positive capacity when zero is not meaningful

Return `ErrInvalidConfig` or a wrapped validation error instead of panicking.

## Numeric Safety

Capacity, threshold, priority, and worker count values should be validated.

Recommended behavior:

- Reject negative sizes
- Use documented defaults for zero values where sensible
- Avoid unsafe integer conversions
- Clamp only when clamping is explicitly documented

## Testing Safety Requirements

Core implementations should have tests for:

- Concurrent `Add`
- `Add` during `Close`
- Flush while adding
- Queue full behavior
- Shutdown drain
- Context cancellation
- Retry cancellation
- Aggregator map copy or swap behavior
- Worker-pool priority fairness
- No goroutine leaks after `Close`

Race tests should pass with:

```sh
go test -race ./...
```
