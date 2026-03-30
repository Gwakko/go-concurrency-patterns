package examples

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func TestGoroutineLeak_Bad(t *testing.T) {
	// BAD: goroutine blocked forever — nobody reads from ch
	before := runtime.NumGoroutine()

	ch := make(chan int)
	go func() {
		ch <- 42 // blocks forever — no receiver
	}()

	time.Sleep(50 * time.Millisecond)
	after := runtime.NumGoroutine()

	if after <= before {
		t.Skip("leak not detected (may be cleaned up)")
	}
	t.Logf("LEAK: goroutines before=%d, after=%d (leaked goroutine stuck on channel send)", before, after)
	// In real code this goroutine leaks for the lifetime of the process
}

func TestGoroutineLeak_Fixed(t *testing.T) {
	// FIXED: use context cancellation to give goroutine an exit path
	before := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan int)

	go func() {
		select {
		case ch <- 42:
		case <-ctx.Done():
			return // clean exit when context cancelled
		}
	}()

	cancel() // goroutine exits via ctx.Done()
	time.Sleep(50 * time.Millisecond)

	after := runtime.NumGoroutine()
	if after > before+1 {
		t.Errorf("goroutine leak: before=%d, after=%d", before, after)
	}
}
