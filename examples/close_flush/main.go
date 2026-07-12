package main

import (
	"context"
	"fmt"
	"time"

	"github.com/foxie-io/gbuffer"
)

type Audit struct {
	Action string
}

func main() {
	writeAudit := gbuffer.Sinker[[]Audit](func(_ context.Context, audits []Audit) error {
		fmt.Printf("write audit records: %d\n", len(audits))
		return nil
	})

	audits, err := gbuffer.NewBatcher[Audit](
		writeAudit,
		gbuffer.WithBatchSize[Audit](100),
	)
	if err != nil {
		panic(err)
	}

	_ = audits.Add(context.Background(), Audit{Action: "user.login"})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := audits.Close(ctx); err != nil {
		panic(err)
	}
}
