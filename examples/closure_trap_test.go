package examples

import (
	"sync"
	"testing"
)

func TestClosureTrap_ModernGo(t *testing.T) {
	// Since Go 1.22+, loop variables are per-iteration.
	// Each goroutine captures its own copy of `i`.
	var wg sync.WaitGroup
	results := make([]int, 5)

	for i := range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = i // Safe in Go 1.22+ — each iteration has own `i`
		}()
	}
	wg.Wait()

	// Verify all unique values present
	seen := make(map[int]bool)
	for _, v := range results {
		seen[v] = true
	}
	if len(seen) != 5 {
		t.Errorf("expected 5 unique values, got %d: %v", len(seen), results)
	}
}

func TestClosureTrap_ExplicitParam(t *testing.T) {
	// Traditional fix — works in ALL Go versions.
	// Pass loop variable as function parameter to create a copy.
	var wg sync.WaitGroup
	results := make(chan int, 5)

	for i := range 5 {
		wg.Add(1)
		go func(val int) { // `val` is a copy of `i`
			defer wg.Done()
			results <- val
		}(i) // pass `i` as argument
	}
	wg.Wait()
	close(results)

	seen := make(map[int]bool)
	for v := range results {
		seen[v] = true
	}
	if len(seen) != 5 {
		t.Errorf("expected 5 unique values, got %d", len(seen))
	}
}
