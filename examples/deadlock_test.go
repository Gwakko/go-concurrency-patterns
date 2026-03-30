package examples

import (
	"testing"
	"time"
)

func TestDeadlock_Bad(t *testing.T) {
	// BAD: two goroutines each waiting on the other's channel
	// This would deadlock — skipping to avoid hanging the test
	t.Skip("would deadlock — shown for educational purposes")

	// ch1 := make(chan int)
	// ch2 := make(chan int)
	// go func() { ch1 <- <-ch2 }() // waits for ch2
	// go func() { ch2 <- <-ch1 }() // waits for ch1
	// Both blocked forever — classic circular wait
}

func TestDeadlock_FixedWithTimeout(t *testing.T) {
	// FIXED: use select with timeout to break the cycle
	ch1 := make(chan int, 1) // buffered breaks blocking
	ch2 := make(chan int, 1)

	go func() {
		select {
		case v := <-ch2:
			ch1 <- v
		case <-time.After(100 * time.Millisecond):
			ch1 <- -1 // fallback value on timeout
		}
	}()

	ch2 <- 42
	result := <-ch1

	if result != 42 {
		t.Errorf("expected 42, got %d", result)
	}
}

func TestDeadlock_FixedWithBuffered(t *testing.T) {
	// FIXED: buffered channel allows send without blocking
	ch := make(chan int, 1) // capacity 1 — send doesn't block
	ch <- 42                // does NOT block because buffer has space
	v := <-ch
	if v != 42 {
		t.Errorf("expected 42, got %d", v)
	}
}
