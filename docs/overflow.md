# Overflow And Durability Design

Overflow is a bounded-store concern. It answers one question: what should happen when the active pending store cannot accept more data?

## Memory Overflow

Memory should support explicit overflow policies.

| Policy | Behavior |
|---|---|
| Error | Return `ErrFull` |
| Drop | Drop the value |
| Block | Wait until memory has space or context ends |
| Spill | Write overflow to Redis, Kafka, or disk |

Flush-early is not a pure memory policy. It belongs to `Batcher` or `Aggregator`, because only those components know how to turn pending data into a flushed payload.

## Shutdown Overflow

Shutdown overflow is separate from normal overflow.

Normal overflow happens during `Add`.

Shutdown overflow happens when `Close(ctx)` cannot flush remaining memory safely before the context expires or the sink fails.

Example behavior:

```text
Close(ctx)
  -> stop Add
  -> try normal flush
  -> if flush fails or timeout is near
  -> spill remaining memory to Redis/Kafka/disk
```

## Durability Levels

| Mode | Meaning | Data loss risk |
|---|---|---:|
| Memory only | Pending data lives only in process memory | High |
| Memory with shutdown drain | Pending data is flushed on graceful close | Medium |
| Memory with spill overflow | Overflow can survive memory pressure | Lower |
| Durable before ack | `Add` succeeds only after persistence | Lowest |

## Recommended Defaults

| Workload | Recommended behavior |
|---|---|
| Logs | Memory with drop or spill |
| Metrics | Memory with drop |
| Video views | Aggregator with flush-early or spill |
| Orders | Durable before ack |
| Payments | Durable before ack |
| Audit events | Durable before ack or shutdown spill |

## Aggregator Overflow

Aggregation has two limits:

- Total input events since last flush
- Unique keys currently held in memory

Use separate options:

```go
WithEventThreshold(1000)
WithKeyThreshold(500)
```

If an aggregate store is full, valid policies include:

- Flush current aggregate early
- Spill raw increments to durable storage
- Block until flush completes
- Return `ErrFull`

For counters such as video views, spilling raw increments is safer than spilling already-merged values because the durable consumer can re-aggregate later.
