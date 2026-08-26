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

func TestBatcherFlushesBySize(t *testing.T) {
	var got [][]int
	b, err := NewBatcher[int](func(_ context.Context, batch []int) error {
		got = append(got, append([]int(nil), batch...))
		return nil
	}, WithBatchSize[int](2))
	if err != nil {
		t.Fatal(err)
	}

	if err := b.Add(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(context.Background(), 2); err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(got, [][]int{{1, 2}}) {
		t.Fatalf("got %v", got)
	}
}

func TestBatcherCloseFlushesPending(t *testing.T) {
	var got []int
	b, err := NewBatcher[int](func(_ context.Context, batch []int) error {
		got = append(got, batch...)
		return nil
	}, WithBatchSize[int](10))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Add(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("got %v", got)
	}
	if err := b.Add(context.Background(), 2); !errors.Is(err, ErrClosed) {
		t.Fatalf("Add after Close error = %v, want ErrClosed", err)
	}
}

func TestBatcherReturnsErrFull(t *testing.T) {
	b, err := NewBatcher[int](func(context.Context, []int) error { return nil }, WithBatchSize[int](10), WithBatchMaxPending[int](1))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Add(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(context.Background(), 2); !errors.Is(err, ErrFull) {
		t.Fatalf("Add error = %v, want ErrFull", err)
	}
}

func TestBatcherConcurrentAdd(t *testing.T) {
	var mu sync.Mutex
	count := 0
	b, err := NewBatcher[int](func(_ context.Context, batch []int) error {
		mu.Lock()
		count += len(batch)
		mu.Unlock()
		return nil
	}, WithBatchSize[int](1000), WithBatchMaxPending[int](2000))
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if err := b.Add(context.Background(), base+j); err != nil {
					t.Errorf("Add error = %v", err)
				}
			}
		}(i * 100)
	}
	wg.Wait()
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count != 1000 {
		t.Fatalf("count = %d, want 1000", count)
	}
}

func TestBatcherFlushInterval(t *testing.T) {
	written := make(chan []int, 1)
	b, err := NewBatcher[int](func(_ context.Context, batch []int) error {
		written <- append([]int(nil), batch...)
		return nil
	}, WithBatchSize[int](10), WithBatchFlushInterval[int](10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(context.Background())
	if err := b.Add(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-written:
		if !reflect.DeepEqual(got, []int{1}) {
			t.Fatalf("got %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for interval flush")
	}
}

func TestBatcherCloseWaitsForPooledFlush(t *testing.T) {
	pool := NewPriorityWorkerPool(WithWorkers(1))
	defer pool.Close(context.Background())

	sinkStarted := make(chan struct{})
	release := make(chan struct{})
	sinkDone := false
	b, err := NewBatcher[int](func(_ context.Context, batch []int) error {
		close(sinkStarted)
		<-release
		sinkDone = true
		return nil
	}, WithBatchPool[int](pool), WithBatchSize[int](10))
	if err != nil {
		t.Fatal(err)
	}

	if err := b.Add(context.Background(), 1); err != nil {
		t.Fatal(err)
	}

	closeErr := make(chan error, 1)
	go func() { closeErr <- b.Close(context.Background()) }()

	select {
	case <-sinkStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for pooled flush to start")
	}
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned %v before sink finished", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-closeErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Close")
	}
	if !sinkDone {
		t.Fatal("sink did not run")
	}
}

func TestBatcherFlushLoopReportsErrors(t *testing.T) {
	errs := make(chan error, 4)
	b, err := NewBatcher[int](func(_ context.Context, batch []int) error {
		return errors.New("boom")
	}, WithBatchSize[int](10), WithBatchFlushInterval[int](5*time.Millisecond), WithBatchOnError[int](func(err error) {
		errs <- err
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(context.Background())
	if err := b.Add(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "boom") {
			t.Fatalf("got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for flush-loop error callback")
	}
}

func TestBatcherCloseConcurrentFlush(t *testing.T) {
	for i := 0; i < 50; i++ {
		var mu sync.Mutex
		total := 0
		pool := NewPriorityWorkerPool(WithWorkers(2))
		b, err := NewBatcher[int](func(_ context.Context, batch []int) error {
			mu.Lock()
			total += len(batch)
			mu.Unlock()
			return nil
		}, WithBatchPool[int](pool), WithBatchSize[int](10))
		if err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 5; j++ {
			if err := b.Add(context.Background(), j); err != nil {
				t.Fatal(err)
			}
		}
		done := make(chan struct{})
		go func() {
			_ = b.Flush(context.Background())
			close(done)
		}()
		if err := b.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		<-done
		mu.Lock()
		if total != 5 {
			mu.Unlock()
			t.Fatalf("iteration %d: total = %d, want 5", i, total)
		}
		mu.Unlock()
		if err := pool.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
