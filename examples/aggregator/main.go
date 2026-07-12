package main

import (
	"context"
	"fmt"
	"time"

	"github.com/foxie-io/gbuffer"
)

func main() {
	ctx := context.Background()

	writeViews := gbuffer.Sinker[map[string]int64](func(_ context.Context, views map[string]int64) error {
		fmt.Printf("bulk update views: %v\n", views)
		return nil
	})

	views, err := gbuffer.NewAggregator[string, int64](
		writeViews,
		gbuffer.SumInt64,
		gbuffer.WithEventThreshold[string, int64](5),
		gbuffer.WithKeyThreshold[string, int64](100),
		gbuffer.WithAggregatorFlushInterval[string, int64](time.Second),
	)
	if err != nil {
		panic(err)
	}
	defer views.Close(ctx)

	_ = views.Add(ctx, "video-1", 1)
	_ = views.Add(ctx, "video-1", 1)
	_ = views.Add(ctx, "video-2", 1)
	_ = views.Add(ctx, "video-1", 1)
	_ = views.Add(ctx, "video-2", 1)
}
