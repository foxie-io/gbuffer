# External Scaling Design

External scaling means running multiple application instances that all use buffers at the same time.

The main question is whether each instance owns only its local memory, or whether instances coordinate through durable shared infrastructure such as Redis, Kafka, a database, or disk-backed queues.

## Scaling Modes

| Mode | Meaning | Use When |
|---|---|---|
| Local memory only | Each process buffers independently | Data can be lost on process crash and duplication is acceptable |
| Local memory with spill | Each process buffers in memory and spills overflow to shared durable storage | Normal traffic should be fast, pressure should be safer |
| Durable before ack | `Add` persists to shared storage before returning success | Data loss must be avoided |
| Durable consumer pool | Instances consume shared durable work with ownership/ack | Work must be distributed across instances |

## Local Memory Per Instance

With memory-only buffering, every application instance owns its own pending data.

```text
app-1 memory -> app-1 worker pool -> sink
app-2 memory -> app-2 worker pool -> sink
app-3 memory -> app-3 worker pool -> sink
```

This is simple and fast, but has tradeoffs:

- Pending data is lost if an instance crashes.
- Priority is local to one instance, not global.
- Backpressure is local to one instance.
- Shutdown drain only protects graceful shutdown, not crashes.

Use this for logs, best-effort metrics, and approximate analytics.

## Shared Durable Storage

For stronger safety, use shared durable storage.

```text
app instances -> Redis/Kafka/database queue -> consumers -> sink
```

Shared durable storage provides:

- Crash recovery
- Cross-instance work distribution
- Pending work visibility
- Reclaiming abandoned work
- Global-ish backpressure depending on backend

It also adds:

- Serialization cost
- Operational dependency
- Delivery semantics to define
- Duplicate handling requirements

## Delivery Semantics

The design should be explicit about guarantees.

| Guarantee | Meaning | Requirement |
|---|---|---|
| At most once | Work may be lost, but not retried | Drop or ack before processing |
| At least once | Work is retried until acked, duplicates are possible | Idempotent sink or dedupe |
| Effectively once | Duplicates may happen, but final effect is once | Idempotency key or transactional write |

Recommended default for durable external scaling: **at least once**.

This means every sink must be safe for duplicate delivery or protected by idempotency.

## Idempotency

Multi-instance durable processing should assume duplicate delivery.

Examples:

- Redis consumer reads a message, writes to DB, then crashes before ack.
- Kafka consumer writes to DB, then crashes before committing offset.
- Network timeout hides whether the sink succeeded.

Use idempotency keys for records such as orders, payments, and audit events.

For counters such as video views, use additive operations and accept that duplicates require either raw-event dedupe or approximate semantics.

## Priority Across Instances

Local priority is easy. Global priority is harder.

If priority must work across multiple application instances, priority needs to exist in the shared backend.

Options:

- Separate Redis streams or Kafka topics per priority
- Priority field plus sorted-set scheduling in Redis
- Separate consumer groups per workload
- Weighted consumers per queue/topic
- Application-level scheduler that pulls higher priority first

Strict global priority can starve low-priority work. Prefer weighted or aging behavior where possible.

## Redis Pattern

Redis Streams are a good fit for durable external scaling.

Recommended behavior:

```text
Add
  -> XADD stream
  -> return nil only after XADD succeeds

Consumer
  -> XREADGROUP
  -> run sink
  -> XACK only after sink succeeds
  -> reclaim stuck messages with XAUTOCLAIM
```

Important design points:

- Create consumer groups during bootstrap.
- Use one consumer name per process instance.
- Use `XAUTOCLAIM` for abandoned pending messages.
- Ack only after the sink succeeds.
- Track pending length and oldest pending age.

Priority options with Redis:

- One stream per priority, read high-priority streams first with fairness.
- One stream per workload, tune consumer counts by workload.
- Sorted set for scheduled or priority work, plus streams for delivery.

## Kafka Pattern

Kafka is a good fit when throughput and partitioned ordering matter.

Recommended behavior:

```text
Add
  -> produce record
  -> return nil only after producer ack according to configured durability

Consumer
  -> read batch
  -> run sink
  -> commit offset only after sink succeeds
```

Important design points:

- Use keys for per-entity ordering.
- Make sinks idempotent because redelivery can happen.
- Commit offsets after successful processing.
- Decide whether priority is represented by topics, partitions, or headers plus custom scheduling.

Kafka priority is usually implemented with separate topics, such as:

```text
events.high
events.normal
events.low
```

Consumers then apply weighted reads across topics.

## Aggregator Across Instances

Aggregation has special scaling concerns.

For memory-only aggregation:

```text
app-1 aggregates video views locally
app-2 aggregates video views locally
app-3 aggregates video views locally
```

This is fast, but each instance flushes partial totals independently.

For safer aggregation:

```text
raw increments -> durable log -> aggregator consumers -> bulk DB update
```

Recommended for view counters when loss matters:

- Persist raw increments durably.
- Consumers aggregate raw increments into maps.
- Flush bulk increments to DB.
- Ack durable messages only after DB update succeeds.

This allows crash recovery and re-aggregation.

## Rebalancing And Ownership

When instances start and stop, work ownership changes.

The durable backend should define ownership:

- Redis Streams: consumer group pending entries and claims
- Kafka: consumer group partitions and offset commits
- Database queue: locked rows or leases

Avoid implementing cross-instance ownership with only in-memory state.

## Backpressure

Backpressure can be local or global.

Local backpressure:

- Memory queue full
- Local worker pool queue full
- Local `Add` blocks or returns `ErrFull`

Global backpressure:

- Redis stream length too high
- Kafka lag too high
- Database queue too large
- Sink latency too high

Expose metrics for both. Local buffers should be able to reject, drop, block, or spill when global backpressure is high.

## Shutdown In Multi-Instance Deployments

Graceful shutdown should:

- Stop accepting new local `Add` calls.
- Flush local memory.
- Submit or persist remaining data.
- Stop consuming new durable messages.
- Finish or release in-flight durable messages.
- Ack only after successful sink writes.

If shutdown cannot finish local memory safely, use shutdown overflow to spill remaining data to shared durable storage.

## Observability

External scaling needs visibility.

Recommended metrics:

- Local pending count
- Local dropped count
- Local spill count
- Worker queue depth
- Job latency
- Sink latency
- Durable queue length
- Durable consumer lag
- Redis pending count and oldest pending age
- Kafka consumer lag
- Retry count
- Dead-letter count

These metrics should include low-cardinality labels such as buffer name, workload, and priority.

## Recommended Defaults

| Workload | Multi-instance recommendation |
|---|---|
| Logs | Local memory, optional spill on pressure |
| Metrics | Local memory, drop allowed |
| Video views | Durable raw increments if accuracy matters; memory aggregator if approximate |
| Orders | Durable before ack with idempotent sink |
| Payments | Durable before ack with idempotent sink |
| Audit events | Durable before ack or shutdown spill |

## Design Rule

Do not pretend local memory is globally coordinated.

If data must survive crashes or move safely between application instances, persist it before acknowledging acceptance.
