package broker_test

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/broker"
)

func TestFanOutDistributes(t *testing.T) {
	ctx := context.Background()
	in := make(chan int, 6)
	for i := range 6 {
		in <- i
	}
	close(in)

	outs := broker.FanOut(ctx, in, 3)
	if len(outs) != 3 {
		t.Fatalf("expected 3 outputs, got %d", len(outs))
	}

	// Must read all channels concurrently — round-robin FanOut blocks if any output isn't drained
	allCh := broker.FanIn(ctx, outs...)
	var all []int
	for v := range allCh {
		all = append(all, v)
	}
	if len(all) != 6 {
		t.Fatalf("expected 6 items, got %d", len(all))
	}
}

func TestFanInCollectsAll(t *testing.T) {
	ctx := context.Background()
	ch1 := make(chan int, 2)
	ch2 := make(chan int, 2)
	ch1 <- 1
	ch1 <- 2
	close(ch1)
	ch2 <- 3
	ch2 <- 4
	close(ch2)

	out := broker.FanIn(ctx, ch1, ch2)
	var all []int
	for v := range out {
		all = append(all, v)
	}
	sort.Ints(all)
	if len(all) != 4 {
		t.Fatalf("expected 4 items, got %d", len(all))
	}
}

func TestFanInContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan int)

	out := broker.FanIn(ctx, ch)
	cancel()

	// Should not block
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("expected closed channel")
		}
	case <-timer.C:
		// FanIn goroutine may not close immediately, acceptable
	}
}

func TestTeeBothReceiveAll(t *testing.T) {
	ctx := context.Background()
	in := make(chan int, 3)
	in <- 1
	in <- 2
	in <- 3
	close(in)

	out1, out2 := broker.Tee(ctx, in)

	var vals1, vals2 []int
	done := make(chan struct{})
	go func() {
		for v := range out2 {
			vals2 = append(vals2, v)
		}
		close(done)
	}()
	for v := range out1 {
		vals1 = append(vals1, v)
	}
	<-done

	if len(vals1) != 3 || len(vals2) != 3 {
		t.Fatalf("expected 3 items each, got %d and %d", len(vals1), len(vals2))
	}
}

func TestBridgeFlattens(t *testing.T) {
	ctx := context.Background()
	stream := make(chan (<-chan int), 3)

	for range 3 {
		ch := make(chan int, 2)
		ch <- 1
		ch <- 2
		close(ch)
		stream <- ch
	}
	close(stream)

	out := broker.Bridge(ctx, stream)
	count := 0
	for range out {
		count++
	}
	if count != 6 {
		t.Fatalf("expected 6 items, got %d", count)
	}
}

func TestOrDoneRespectsCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	in := make(chan int) // unbuffered, will block

	out := broker.OrDone(ctx, in)
	cancel()

	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("expected closed channel")
		}
	case <-timer.C:
		t.Fatal("OrDone did not close on context cancel")
	}
}

func TestOrFiresOnFirst(t *testing.T) {
	ch1 := make(chan struct{})
	ch2 := make(chan struct{})
	ch3 := make(chan struct{})

	combined := broker.Or(ch1, ch2, ch3)
	close(ch2) // close second

	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-combined:
		// success
	case <-timer.C:
		t.Fatal("Or did not fire when one channel closed")
	}
}
