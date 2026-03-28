package pipeline_test

import (
	"sync"
	"testing"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/pipeline"
)

func TestCondQueueProducerConsumer(t *testing.T) {
	q := pipeline.NewCondQueue[int]()
	var wg sync.WaitGroup

	// Producer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 10 {
			q.Enqueue(i)
		}
		q.Close()
	}()

	// Consumer
	var received []int
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			v, ok := q.Dequeue()
			if !ok {
				return
			}
			received = append(received, v)
		}
	}()

	wg.Wait()
	if len(received) != 10 {
		t.Fatalf("expected 10 items, got %d", len(received))
	}
}

func TestCondQueueCloseWakesWaiters(t *testing.T) {
	q := pipeline.NewCondQueue[int]()
	done := make(chan struct{})

	go func() {
		_, ok := q.Dequeue() // will block
		if ok {
			t.Error("expected false from closed empty queue")
		}
		close(done)
	}()

	time.Sleep(50 * time.Millisecond)
	q.Close()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Dequeue did not wake on Close")
	}
}

func TestCondQueueMultipleConsumers(t *testing.T) {
	q := pipeline.NewCondQueue[int]()
	const items = 100
	const consumers = 5

	var mu sync.Mutex
	var received []int
	var wg sync.WaitGroup

	for range consumers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				v, ok := q.Dequeue()
				if !ok {
					return
				}
				mu.Lock()
				received = append(received, v)
				mu.Unlock()
			}
		}()
	}

	for i := range items {
		q.Enqueue(i)
	}
	q.Close()

	wg.Wait()
	if len(received) != items {
		t.Fatalf("expected %d items, got %d", items, len(received))
	}
}
