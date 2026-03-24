package monitor

import (
	"context"
	"time"
)

// Result wraps a value with an optional error.
type Result[T any] struct {
	Value T
	Err   error
}

// DoWorkWithHeartbeat runs work in a goroutine and emits heartbeats at interval.
// Heartbeats stop when work completes or context is cancelled.
func DoWorkWithHeartbeat[T any](
	ctx context.Context,
	interval time.Duration,
	work func(ctx context.Context) (T, error),
) (<-chan struct{}, <-chan Result[T]) {
	heartbeat := make(chan struct{}, 1)
	results := make(chan Result[T], 1)

	go func() {
		defer close(heartbeat)
		defer close(results)

		done := make(chan Result[T], 1)
		go func() {
			val, err := work(ctx)
			done <- Result[T]{Value: val, Err: err}
		}()

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case r := <-done:
				results <- r
				return
			case <-ticker.C:
				select {
				case heartbeat <- struct{}{}: // non-blocking heartbeat
				default:
				}
			case <-ctx.Done():
				results <- Result[T]{Err: ctx.Err()}
				return
			}
		}
	}()

	return heartbeat, results
}
