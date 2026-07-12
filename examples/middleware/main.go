package main

import (
	"context"
	"fmt"
	"time"

	"github.com/foxie-io/gbuffer"
)

type Event struct {
	Message string
}

func metrics[T any](name string) gbuffer.Middleware[T] {
	return func(next gbuffer.Sinker[T]) gbuffer.Sinker[T] {
		return func(ctx context.Context, payload T) error {
			start := time.Now()
			err := next(ctx, payload)
			fmt.Printf("sink=%s duration=%s err=%v\n", name, time.Since(start), err)
			return err
		}
	}
}

func main() {
	ctx := context.Background()

	writeEvents := gbuffer.Sinker[[]Event](func(_ context.Context, events []Event) error {
		fmt.Printf("write events: %d\n", len(events))
		return nil
	})

	events, err := gbuffer.NewBatcher[Event](
		writeEvents,
		gbuffer.WithBatchSize[Event](2),
		gbuffer.WithBatchSinkMiddleware[Event](metrics[[]Event]("events")),
	)
	if err != nil {
		panic(err)
	}
	defer events.Close(ctx)

	_ = events.Add(ctx, Event{Message: "one"})
	_ = events.Add(ctx, Event{Message: "two"})
}
