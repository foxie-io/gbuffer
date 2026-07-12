package gbuffer

import (
	"context"
	"testing"
)

func BenchmarkBatcherAdd(b *testing.B) {
	buf, err := NewBatcher[int](func(context.Context, []int) error { return nil }, WithBatchSize[int](1024), WithBatchMaxPending[int](2048))
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := buf.Add(ctx, i); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAggregatorAdd(b *testing.B) {
	agg, err := NewAggregator[int, int64](func(context.Context, map[int]int64) error { return nil }, SumInt64, WithEventThreshold[int, int64](4096), WithKeyThreshold[int, int64](1024))
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := agg.Add(ctx, i%1024, 1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPriorityWorkerPoolSubmit(b *testing.B) {
	pool := NewPriorityWorkerPool(WithWorkers(1), WithQueueSize(b.N+1))
	ctx := context.Background()
	job := testJob{}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := pool.Submit(ctx, job); err != nil {
			b.Fatal(err)
		}
	}
	if err := pool.Close(ctx); err != nil {
		b.Fatal(err)
	}
}
