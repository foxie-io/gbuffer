# Benchmarks

Benchmarks focus on the low-memory, fast-path behavior of the core package.

Run them with:

```sh
go test -bench=. -benchmem ./...
```

Latest local result:

```text
goos: darwin
goarch: arm64
pkg: gbuffer
cpu: Apple M1
BenchmarkBatcherAdd-8                  81818955    14.41 ns/op    8 B/op    0 allocs/op
BenchmarkAggregatorAdd-8               23008322    50.87 ns/op   72 B/op    0 allocs/op
BenchmarkPriorityWorkerPoolSubmit-8     3748939   322.7 ns/op    48 B/op    2 allocs/op
```

## What These Measure

| Benchmark | Measures |
|---|---|
| `BenchmarkBatcherAdd` | Appending values to an in-memory batcher until flush threshold |
| `BenchmarkAggregatorAdd` | Merging repeated key/value updates into an in-memory map |
| `BenchmarkPriorityWorkerPoolSubmit` | Submitting jobs into the shared priority pool |

## Interpretation

`Batcher.Add` is the cheapest path. It is a mutex-protected append and only flushes when the threshold is reached.

`Aggregator.Add` is slower because it performs map access and value combination.

`PriorityWorkerPool.Submit` is slower than local buffering because it pushes into a heap and coordinates worker wakeup.

## Performance Goals

- Keep the hot path allocation-free where possible.
- Avoid copying slices/maps until flush time.
- Rotate pending storage on flush instead of copying every input.
- Keep worker pool generic-free so different payload types share one scheduler.
- Keep Redis, Kafka, retries, and observability outside the core fast path unless explicitly configured.

## Notes

Benchmarks are hardware-sensitive. Treat these numbers as a local baseline, not a universal guarantee.

When changing implementation details, compare with:

```sh
go test -bench=. -benchmem ./... > before.txt
go test -bench=. -benchmem ./... > after.txt
```

Use `benchstat` when available for clearer comparison.
