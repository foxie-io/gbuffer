# Redis Example

Redis is intentionally not part of the core package. Use it as an external durability layer around `Add` or as a consumer source that eventually calls a typed `Sinker`.

## Durable Before Ack

Use this when `Add` should return `nil` only after the event is persisted.

```go
type RedisDurableBatcher[T any] struct {
    stream string
    encode func(T) ([]byte, error)
    batcher *gbuffer.Batcher[T]
    client redis.UniversalClient
}

func (b *RedisDurableBatcher[T]) Add(ctx context.Context, value T) error {
    data, err := b.encode(value)
    if err != nil {
        return fmt.Errorf("encode redis value: %w", err)
    }

    if err := b.client.XAdd(ctx, &redis.XAddArgs{
        Stream: b.stream,
        Values: map[string]any{"data": data},
    }).Err(); err != nil {
        return fmt.Errorf("persist redis value: %w", err)
    }

    return nil
}
```

Consumer side:

```go
for {
    messages := readRedisGroup(ctx)
    batch := decodeMessages[Event](messages)

    if err := writeEvents(ctx, batch); err != nil {
        return err
    }

    ackRedisMessages(ctx, messages)
}
```

## Redis As Overflow Spill

Use this when memory should be fast, but overflow should survive pressure.

```text
Add(value)
  -> try memory batcher
  -> if ErrFull, XADD value to Redis stream
  -> return nil only if Redis accepts it
```

```go
func Add(ctx context.Context, value Event) error {
    err := memory.Add(ctx, value)
    if err == nil {
        return nil
    }
    if !errors.Is(err, gbuffer.ErrFull) {
        return err
    }
    return redisSpill.Add(ctx, value)
}
```

## Recommended Redis Stream Rules

- Use one consumer name per application instance.
- Ack only after the sink succeeds.
- Reclaim abandoned messages with `XAUTOCLAIM`.
- Track pending count and oldest pending age.
- Make sinks idempotent because delivery is at least once.
