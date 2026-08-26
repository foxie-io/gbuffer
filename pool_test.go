package gbuffer

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type testJob struct {
	priority int
	run      func() error
}

func (j testJob) Priority() int { return j.priority }
func (j testJob) Run(context.Context) error {
	if j.run == nil {
		return nil
	}
	return j.run()
}

func TestPriorityWorkerPoolRunsByPriority(t *testing.T) {
	pool := NewPriorityWorkerPool(WithWorkers(1), WithQueueSize(10))
	start := make(chan struct{})
	var mu sync.Mutex
	var got []int

	if err := pool.Submit(context.Background(), testJob{priority: 0, run: func() error {
		<-start
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	for _, priority := range []int{1, 10, 5} {
		p := priority
		if err := pool.Submit(context.Background(), testJob{priority: p, run: func() error {
			mu.Lock()
			got = append(got, p)
			mu.Unlock()
			return nil
		}}); err != nil {
			t.Fatal(err)
		}
	}
	close(start)
	if err := pool.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []int{10, 5, 1}) {
		t.Fatalf("got %v", got)
	}
}

func TestPriorityWorkerPoolErrFullAndClosed(t *testing.T) {
	pool := NewPriorityWorkerPool(WithWorkers(1), WithQueueSize(1))
	block := make(chan struct{})
	started := make(chan struct{})
	_ = pool.Submit(context.Background(), testJob{run: func() error {
		close(started)
		<-block
		return nil
	}})
	<-started
	if err := pool.Submit(context.Background(), testJob{}); err != nil {
		t.Fatal(err)
	}
	if err := pool.Submit(context.Background(), testJob{}); !errors.Is(err, ErrFull) {
		t.Fatalf("Submit error = %v, want ErrFull", err)
	}
	close(block)
	if err := pool.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := pool.Submit(context.Background(), testJob{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit after Close error = %v, want ErrClosed", err)
	}
}

func TestPriorityWorkerPoolCloseContext(t *testing.T) {
	pool := NewPriorityWorkerPool(WithWorkers(1), WithQueueSize(1))
	block := make(chan struct{})
	defer close(block)
	_ = pool.Submit(context.Background(), testJob{run: func() error { <-block; return nil }})
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := pool.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v, want deadline", err)
	}
}

func TestPriorityWorkerPoolCollectsAllJobErrors(t *testing.T) {
	pool := NewPriorityWorkerPool(WithWorkers(1), WithQueueSize(10))
	_ = pool.Submit(context.Background(), testJob{priority: 3, run: func() error { return errors.New("alpha") }})
	_ = pool.Submit(context.Background(), testJob{priority: 2, run: func() error { return errors.New("beta") }})
	_ = pool.Submit(context.Background(), testJob{priority: 1, run: func() error { return nil }})

	err := pool.Close(context.Background())
	if err == nil {
		t.Fatal("want joined job errors, got nil")
	}
	if !strings.Contains(err.Error(), "alpha") || !strings.Contains(err.Error(), "beta") {
		t.Fatalf("joined error missing entries: %v", err)
	}
}
