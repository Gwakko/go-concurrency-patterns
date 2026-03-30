package examples

import (
	"sync"
	"testing"
)

func TestRaceCondition_Bad(t *testing.T) {
	// BAD: concurrent map writes cause panic
	// Run with `go test -race` to detect
	t.Skip("would panic with concurrent map writes — shown for educational purposes")

	// m := make(map[int]int)
	// for i := range 100 {
	//     go func() { m[i] = i }() // DATA RACE: concurrent write to map
	// }
}

func TestRaceCondition_FixedMutex(t *testing.T) {
	// FIXED: protect map with sync.Mutex
	var mu sync.Mutex
	m := make(map[int]int)
	var wg sync.WaitGroup

	for i := range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			mu.Lock()
			m[i] = i
			mu.Unlock()
		}()
	}
	wg.Wait()

	if len(m) != 100 {
		t.Errorf("expected 100 entries, got %d", len(m))
	}
}

func TestRaceCondition_FixedSyncMap(t *testing.T) {
	// FIXED: use sync.Map (no external lock needed)
	var m sync.Map
	var wg sync.WaitGroup

	for i := range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.Store(i, i)
		}()
	}
	wg.Wait()

	count := 0
	m.Range(func(_, _ any) bool {
		count++
		return true
	})
	if count != 100 {
		t.Errorf("expected 100 entries, got %d", count)
	}
}
