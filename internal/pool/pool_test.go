package pool_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/pool"
)

func TestPoolBasicExecution(t *testing.T) {
	p := pool.New[int](context.Background(), 2)
	for i := range 5 {
		v := i
		p.Submit(func(_ context.Context) (int, error) {
			return v * 2, nil
		})
	}
	results, err := p.Wait()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 5 {
		t.Fatalf("expected 5 results, got %d", len(results))
	}
}

func TestPoolContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := pool.New[int](ctx, 2)

	p.Submit(func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	})

	cancel()
	_, err := p.Wait()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestPoolErrorPropagation(t *testing.T) {
	p := pool.New[int](context.Background(), 2)
	expected := errors.New("task failed")

	p.Submit(func(_ context.Context) (int, error) {
		return 0, expected
	})

	_, err := p.Wait()
	if !errors.Is(err, expected) {
		t.Fatalf("expected %v, got %v", expected, err)
	}
}

func TestPoolBoundedConcurrency(t *testing.T) {
	maxWorkers := 3
	p := pool.New[int](context.Background(), maxWorkers)
	var concurrent atomic.Int32
	var maxConcurrent atomic.Int32

	for range 20 {
		p.Submit(func(_ context.Context) (int, error) {
			cur := concurrent.Add(1)
			for {
				old := maxConcurrent.Load()
				if cur <= old || maxConcurrent.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
			concurrent.Add(-1)
			return 0, nil
		})
	}

	p.Wait()
	if max := maxConcurrent.Load(); max > int32(maxWorkers) {
		t.Fatalf("max concurrent %d exceeded workers %d", max, maxWorkers)
	}
}
