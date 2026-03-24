package stats_test

import (
	"sync"
	"testing"

	"github.com/gwakko/go-concurrency-patterns/internal/stats"
)

func TestConcurrentIncrements(t *testing.T) {
	s := stats.New()
	const goroutines = 100
	const perGoroutine = 1000

	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perGoroutine {
				s.IncrFetched()
				s.IncrParsed()
				s.IncrErrors()
				s.IncrCompleted()
			}
		}()
	}
	wg.Wait()

	snap := s.Current()
	expected := int64(goroutines * perGoroutine)
	if snap.Fetched != expected {
		t.Errorf("fetched: got %d, want %d", snap.Fetched, expected)
	}
	if snap.Parsed != expected {
		t.Errorf("parsed: got %d, want %d", snap.Parsed, expected)
	}
	if snap.Errors != expected {
		t.Errorf("errors: got %d, want %d", snap.Errors, expected)
	}
	if snap.Completed != expected {
		t.Errorf("completed: got %d, want %d", snap.Completed, expected)
	}
}

func TestShutdownFlag(t *testing.T) {
	s := stats.New()
	if s.IsShutdown() {
		t.Fatal("should not be shutdown initially")
	}
	s.SetShutdown()
	if !s.IsShutdown() {
		t.Fatal("should be shutdown after SetShutdown")
	}
}

func TestUpdateSnapshot(t *testing.T) {
	s := stats.New()
	s.IncrFetched()
	s.IncrFetched()

	ok := s.UpdateSnapshot()
	if !ok {
		t.Fatal("UpdateSnapshot should succeed without contention")
	}

	snap := s.LoadSnapshot()
	if snap == nil {
		t.Fatal("snapshot should not be nil after update")
	}
	if snap.Fetched != 2 {
		t.Errorf("snapshot fetched: got %d, want 2", snap.Fetched)
	}
}
