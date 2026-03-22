package broker

import (
	"context"
	"sync"
)

// FanOut distributes items from one input channel to N output channels round-robin.
func FanOut[T any](ctx context.Context, in <-chan T, n int) []<-chan T {
	outs := make([]chan T, n)
	readOnly := make([]<-chan T, n)
	for i := range n {
		outs[i] = make(chan T)
		readOnly[i] = outs[i]
	}

	go func() {
		defer func() {
			for _, ch := range outs {
				close(ch)
			}
		}()
		i := 0
		for item := range in {
			select {
			case outs[i%n] <- item:
				i++
			case <-ctx.Done():
				return
			}
		}
	}()

	return readOnly
}

// FanIn merges N input channels into one output channel.
func FanIn[T any](ctx context.Context, channels ...<-chan T) <-chan T {
	out := make(chan T)
	var wg sync.WaitGroup

	for _, ch := range channels {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range ch {
				select {
				case out <- item:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}
