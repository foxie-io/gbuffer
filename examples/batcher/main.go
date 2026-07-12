package main

import (
	"context"
	"fmt"
	"time"

	"github.com/foxie-io/gbuffer"
)

type Log struct {
	Message string
}

func main() {
	ctx := context.Background()

	writeLogs := gbuffer.Sinker[[]Log](func(_ context.Context, logs []Log) error {
		fmt.Printf("write %d logs\n", len(logs))
		return nil
	})

	logs, err := gbuffer.NewBatcher[Log](
		writeLogs,
		gbuffer.WithBatchSize[Log](3),
		gbuffer.WithBatchFlushInterval[Log](time.Second),
	)
	if err != nil {
		panic(err)
	}
	defer logs.Close(ctx)

	_ = logs.Add(ctx, Log{Message: "one"})
	_ = logs.Add(ctx, Log{Message: "two"})
	_ = logs.Add(ctx, Log{Message: "three"})
}
