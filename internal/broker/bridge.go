package broker

import "context"

// Bridge flattens a channel of channels into a single output channel.
func Bridge[T any](ctx context.Context, chanStream <-chan <-chan T) <-chan T {
	out := make(chan T)

	go func() {
		defer close(out)
		for {
			var stream <-chan T
			select {
			case maybe, ok := <-chanStream:
				if !ok {
					return
				}
				stream = maybe
			case <-ctx.Done():
				return
			}

			for item := range stream {
				select {
				case out <- item:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out
}
