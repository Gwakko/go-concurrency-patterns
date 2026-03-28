package pipeline

import "sync"

// CondQueue is a thread-safe queue using sync.Cond for producer/consumer signaling.
type CondQueue[T any] struct {
	mu     sync.Mutex
	cond   *sync.Cond
	items  []T
	closed bool
}

func NewCondQueue[T any]() *CondQueue[T] {
	q := &CondQueue[T]{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Enqueue adds an item and signals one waiting consumer. Returns false if closed.
func (q *CondQueue[T]) Enqueue(item T) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	q.items = append(q.items, item)
	q.cond.Signal()
	return true
}

// Dequeue removes and returns the next item. Blocks if empty via cond.Wait.
// Returns (value, false) if queue is closed and empty.
func (q *CondQueue[T]) Dequeue() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 && !q.closed {
		q.cond.Wait() // atomically unlocks, sleeps, re-locks on wake
	}
	if len(q.items) == 0 {
		var zero T
		return zero, false
	}
	item := q.items[0]
	q.items = q.items[1:]
	return item, true
}

// Close signals all waiting consumers to wake up and check the closed state.
func (q *CondQueue[T]) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.cond.Broadcast() // wake ALL waiters
}

// Len returns current queue length.
func (q *CondQueue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
