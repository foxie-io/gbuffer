# Error Handling Design

Errors should make it clear whether data was accepted, rejected, dropped, persisted, flushed, or lost.

The library should return errors with stable sentinel values for expected states and wrap lower-level failures with operation context.

## Sentinel Errors

Core errors should be inspectable with `errors.Is`.

```go
var (
    ErrClosed   = errors.New("gbuffer: closed")
    ErrFull     = errors.New("gbuffer: full")
    ErrDropped  = errors.New("gbuffer: dropped")
    ErrRejected = errors.New("gbuffer: rejected")
)
```

Recommended meanings:

| Error | Meaning |
|---|---|
| `ErrClosed` | Buffer or pool is closed and no longer accepts input |
| `ErrFull` | Bounded memory or queue cannot accept input |
| `ErrDropped` | Input was intentionally dropped by policy |
| `ErrRejected` | Middleware rejected input as invalid or unsafe |

Context errors should pass through unchanged enough for `errors.Is` checks:

```go
errors.Is(err, context.Canceled)
errors.Is(err, context.DeadlineExceeded)
```

## Add Error Semantics

`Add` should answer whether the input was accepted.

```go
err := logs.Add(ctx, log)
```

Possible outcomes:

| Result | Meaning |
|---|---|
| `nil` | Input was accepted, skipped intentionally, or persisted depending on configured policy |
| `ErrClosed` | Buffer is closed |
| `ErrFull` | Memory or queue is full and policy returns errors |
| `ErrDropped` | Drop policy reports drops as errors |
| `ErrRejected` | Add middleware rejected input |
| `context.Canceled` | Caller cancelled before acceptance |
| `context.DeadlineExceeded` | Deadline expired before acceptance |

Important: if a durable-before-ack policy is configured, `Add` should return `nil` only after the input is persisted.

## Flush Error Semantics

`Flush` should answer whether currently pending data was submitted or written successfully, depending on whether a worker pool is used.

```go
err := buffer.Flush(ctx)
```

If a worker pool is configured, `Flush` may mean "submitted as jobs" rather than "sink completed". The chosen behavior should be documented clearly.

Recommended default:

```text
Flush(ctx) submits pending jobs and waits for those jobs to finish.
```

For fire-and-forget use cases, expose a separate option rather than changing the meaning silently.

## Close Error Semantics

`Close` should drain safely.

```text
Close(ctx)
  -> stop accepting Add
  -> flush pending memory
  -> wait for submitted jobs
  -> return joined errors if multiple independent failures happened
```

Use `errors.Join` when shutdown has multiple independent errors, such as context cancellation plus a failed final flush.

## Wrapping

Wrap lower-level errors with operation context.

```go
return fmt.Errorf("flush batch: %w", err)
return fmt.Errorf("submit job: %w", err)
return fmt.Errorf("spill overflow: %w", err)
return fmt.Errorf("persist durable entry: %w", err)
```

Error strings should be lowercase and have no trailing punctuation.

## Logging Rule

Library code should return errors, not log them.

Application code decides where to log.

Do not log and return the same error from the library. That creates duplicate logs in production.

## Middleware Errors

Add middleware should return:

- `nil` for intentional skips
- `ErrRejected` for invalid input
- wrapped lower-level errors for failed checks, such as idempotency store failures

Sink middleware should return:

- wrapped sink errors
- retry exhaustion errors wrapping the last failure
- dead-letter errors only if dead-letter write fails

## Retry Errors

Retry must respect context cancellation.

```text
for each attempt:
  -> check ctx
  -> call next sink
  -> if retryable, wait with select on ctx.Done()
```

When retries are exhausted, return an error that wraps the last sink error.

## Drop Policy

Drop behavior should be explicit.

Some workloads want drops to be silent, such as best-effort metrics. Others want drops to be visible.

Recommended options:

```go
WithDropSilent()
WithDropError()
WithDropHandler(func(context.Context, DropInfo) error)
```

If a drop handler fails, return a wrapped error unless the policy explicitly ignores handler failures.

## Error Ownership

The component that observes the failure should add context, then return it.

The top-level application owns logging, alerting, and process decisions.
