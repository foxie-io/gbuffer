# Kafka Example

Kafka is intentionally not part of the core package. Use it as a durable transport before data reaches the typed sink.

## Durable Producer

Use this when `Add` should publish to Kafka before returning success.

```go
type KafkaDurableBatcher[T any] struct {
    topic  string
    key    func(T) []byte
    encode func(T) ([]byte, error)
    writer *kafka.Writer
}

func (b *KafkaDurableBatcher[T]) Add(ctx context.Context, value T) error {
    data, err := b.encode(value)
    if err != nil {
        return fmt.Errorf("encode kafka value: %w", err)
    }

    if err := b.writer.WriteMessages(ctx, kafka.Message{
        Topic: b.topic,
        Key:   b.key(value),
        Value: data,
    }); err != nil {
        return fmt.Errorf("publish kafka value: %w", err)
    }

    return nil
}
```

## Consumer To Batcher

Kafka consumers can decode records and feed a local `Batcher[T]` or `Aggregator[K,V]`.

```text
Kafka records
  -> decode
  -> local batcher or aggregator
  -> flushed SinkJob
  -> sink
  -> commit offset after success
```

For normal events:

```go
events, _ := gbuffer.NewBatcher[Event](writeEvents)

for {
    msg := reader.FetchMessage(ctx)
    event := decodeEvent(msg.Value)

    if err := events.Add(ctx, event); err != nil {
        return err
    }
    if err := events.Flush(ctx); err != nil {
        return err
    }
    commitMessage(ctx, msg)
}
```

For counters:

```go
views, _ := gbuffer.NewAggregator[string, int64](writeViews, gbuffer.SumInt64)

for {
    msg := reader.FetchMessage(ctx)
    videoID := string(msg.Key)

    if err := views.Add(ctx, videoID, 1); err != nil {
        return err
    }
    commitMessage(ctx, msg)
}
```

## Recommended Kafka Rules

- Use record keys for per-entity ordering.
- Commit offsets only after sink success.
- Make sinks idempotent because redelivery is possible.
- Model priority with separate topics, such as `events.high`, `events.normal`, and `events.low`.
