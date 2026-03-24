package stats

import "sync/atomic"

// Snapshot is an immutable point-in-time view of statistics.
type Snapshot struct {
	Fetched   int64 `json:"fetched"`
	Parsed    int64 `json:"parsed"`
	Errors    int64 `json:"errors"`
	Completed int64 `json:"completed"`
}

// Stats provides lock-free atomic counters for concurrent statistics.
type Stats struct {
	fetched   atomic.Int64
	parsed    atomic.Int64
	errors    atomic.Int64
	completed atomic.Int64
	shutdown  atomic.Bool
	snapshot  atomic.Pointer[Snapshot]
}

func New() *Stats { return &Stats{} }

func (s *Stats) IncrFetched()   { s.fetched.Add(1) }
func (s *Stats) IncrParsed()    { s.parsed.Add(1) }
func (s *Stats) IncrErrors()    { s.errors.Add(1) }
func (s *Stats) IncrCompleted() { s.completed.Add(1) }

func (s *Stats) SetShutdown()      { s.shutdown.Store(true) }
func (s *Stats) IsShutdown() bool  { return s.shutdown.Load() }

// Current reads all atomic counters into a Snapshot.
func (s *Stats) Current() Snapshot {
	return Snapshot{
		Fetched:   s.fetched.Load(),
		Parsed:    s.parsed.Load(),
		Errors:    s.errors.Load(),
		Completed: s.completed.Load(),
	}
}

// UpdateSnapshot atomically replaces the cached snapshot using CAS.
// Returns false if another goroutine updated concurrently (optimistic locking).
func (s *Stats) UpdateSnapshot() bool {
	current := s.Current()
	old := s.snapshot.Load()
	return s.snapshot.CompareAndSwap(old, &current)
}

// LoadSnapshot returns the last cached snapshot (may be stale).
func (s *Stats) LoadSnapshot() *Snapshot {
	return s.snapshot.Load()
}
