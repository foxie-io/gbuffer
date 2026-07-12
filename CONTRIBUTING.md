# Contributing

Contributions are welcome.

`gbuffer` is designed to stay small, fast, and explicit. Changes should preserve the core split:

```text
Batcher / Aggregator = shape and flush data
Memory / Redis / Kafka = hold pending data
WorkerPool = schedule jobs
Overflow = bounded store behavior
Middleware = optional behavior around add or sink
```

## Before Opening A PR

- Open an issue first for large API changes.
- Keep PRs focused on one behavior or fix.
- Add tests for new behavior.
- Update docs or examples when public behavior changes.
- Keep external dependencies out of core unless there is a strong reason.

## Development

Run tests:

```sh
go test ./...
```

Run race tests:

```sh
go test -race ./...
```

Run benchmarks:

```sh
go test -bench=. -benchmem ./...
```

Format code:

```sh
gofmt -w *.go examples/*/*.go
```

## Design Guidelines

- Prefer small APIs over broad abstractions.
- Prefer typed generics over `any`.
- Keep `WorkerPool` non-generic so different payload types can share one scheduler.
- Keep Redis, Kafka, database queues, and disk queues outside the core package unless explicitly accepted.
- Avoid hidden data loss. Drops, spills, and durability should be visible in configuration.
- Do not log and return the same error from library code.
- Public methods should be concurrency-safe unless documented otherwise.

## Tests Expected For Core Changes

- Unit tests for normal behavior.
- Context cancellation tests when adding blocking behavior.
- Race-safe tests for concurrent `Add`, `Flush`, and `Close` behavior.
- Benchmarks for hot-path changes.

## Commit Style

Use short, direct commit messages.

Examples:

```text
add aggregator key threshold
fix pool close wakeup
document redis spill recovery
```

## Code Of Conduct

By participating, you agree to follow `CODE_OF_CONDUCT.md`.
