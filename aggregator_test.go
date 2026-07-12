package gbuffer

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
)

func TestAggregatorCombinesValues(t *testing.T) {
	var got map[string]int64
	a, err := NewAggregator[string, int64](func(_ context.Context, values map[string]int64) error {
		got = values
		return nil
	}, SumInt64, WithEventThreshold[string, int64](3))
	if err != nil {
		t.Fatal(err)
	}

	_ = a.Add(context.Background(), "v1", 1)
	_ = a.Add(context.Background(), "v1", 1)
	if err := a.Add(context.Background(), "v2", 1); err != nil {
		t.Fatal(err)
	}

	expected := map[string]int64{"v1": 2, "v2": 1}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("got %v, want %v", got, expected)
	}
}

func TestAggregatorKeyThreshold(t *testing.T) {
	var got map[string]int64
	a, err := NewAggregator[string, int64](func(_ context.Context, values map[string]int64) error {
		got = values
		return nil
	}, SumInt64, WithEventThreshold[string, int64](100), WithKeyThreshold[string, int64](2))
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Add(context.Background(), "v1", 1)
	if err := a.Add(context.Background(), "v2", 1); err != nil {
		t.Fatal(err)
	}
	expected := map[string]int64{"v1": 1, "v2": 1}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("got %v, want %v", got, expected)
	}
}

func TestAggregatorCloseAndErrClosed(t *testing.T) {
	var got map[string]int64
	a, err := NewAggregator[string, int64](func(_ context.Context, values map[string]int64) error {
		got = values
		return nil
	}, SumInt64)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Add(context.Background(), "v1", 1); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got["v1"] != 1 {
		t.Fatalf("got %v", got)
	}
	if err := a.Add(context.Background(), "v1", 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Add after Close error = %v, want ErrClosed", err)
	}
}

func TestAggregatorConcurrentAdd(t *testing.T) {
	a, err := NewAggregator[int, int64](func(context.Context, map[int]int64) error { return nil }, SumInt64, WithEventThreshold[int, int64](2000))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(key int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if err := a.Add(context.Background(), key, 1); err != nil {
					t.Errorf("Add error = %v", err)
				}
			}
		}(i)
	}
	wg.Wait()
	payload, err := a.drain(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if payload[i] != 100 {
			t.Fatalf("payload[%d] = %d, want 100", i, payload[i])
		}
	}
}
