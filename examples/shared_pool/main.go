package main

import (
	"context"
	"fmt"

	"github.com/foxie-io/gbuffer"
)

type Log struct {
	Message string
}

type Order struct {
	ID string
}

func main() {
	ctx := context.Background()
	pool := gbuffer.NewPriorityWorkerPool(
		gbuffer.WithWorkers(2),
		gbuffer.WithQueueSize(1000),
	)
	defer pool.Close(ctx)

	logs, err := gbuffer.NewBatcher[Log](
		func(_ context.Context, logs []Log) error {
			fmt.Printf("write logs: %d\n", len(logs))
			return nil
		},
		gbuffer.WithBatchPool[Log](pool),
		gbuffer.WithBatchPriority[Log](10),
		gbuffer.WithBatchSize[Log](2),
	)
	if err != nil {
		panic(err)
	}
	defer logs.Close(ctx)

	orders, err := gbuffer.NewBatcher[Order](
		func(_ context.Context, orders []Order) error {
			fmt.Printf("write orders: %d\n", len(orders))
			return nil
		},
		gbuffer.WithBatchPool[Order](pool),
		gbuffer.WithBatchPriority[Order](1),
		gbuffer.WithBatchSize[Order](2),
	)
	if err != nil {
		panic(err)
	}
	defer orders.Close(ctx)

	_ = logs.Add(ctx, Log{Message: "log-1"})
	_ = logs.Add(ctx, Log{Message: "log-2"})
	_ = orders.Add(ctx, Order{ID: "order-1"})
	_ = orders.Add(ctx, Order{ID: "order-2"})
}
