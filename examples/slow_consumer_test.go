package examples

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestSlowConsumer_FixedBufferedDrop(t *testing.T) {
	// FIXED: buffered channel with drop policy.
	// Producer doesn't block — drops items when buffer is full.
	ch := make(chan int, 10) // buffer absorbs bursts
	var dropped atomic.Int64
	var sent atomic.Int64

	// Fast producer
	go func() {
		for i := range 100 {
			select {
			case ch <- i:
				sent.Add(1)
			default:
				dropped.Add(1) // drop when buffer full instead of blocking
			}
		}
		close(ch)
	}()

	// Slow consumer
	var received int
	for range ch {
		time.Sleep(5 * time.Millisecond)
		received++
	}

	t.Logf("sent=%d, received=%d, dropped=%d", sent.Load(), received, dropped.Load())

	total := int64(received) + dropped.Load()
	if total != 100 {
		t.Errorf("sent + dropped should be 100, got %d", total)
	}
}
