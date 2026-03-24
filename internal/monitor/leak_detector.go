package monitor

import (
	"runtime"
	"testing"
	"time"
)

// GoroutineCount returns the current number of goroutines.
func GoroutineCount() int {
	return runtime.NumGoroutine()
}

// AssertNoLeaks returns a cleanup function that checks goroutine count.
// Usage: defer AssertNoLeaks(t)()
func AssertNoLeaks(t testing.TB) func() {
	t.Helper()
	before := runtime.NumGoroutine()
	return func() {
		t.Helper()
		// Give goroutines time to clean up
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			after := runtime.NumGoroutine()
			if after <= before+2 { // tolerance for runtime goroutines
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		after := runtime.NumGoroutine()
		if after > before+2 {
			t.Errorf("goroutine leak: before=%d, after=%d", before, after)
		}
	}
}
