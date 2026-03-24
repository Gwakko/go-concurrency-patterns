package ratelimit

import (
	"context"
	"time"
)

// Limiter implements token bucket rate limiting using channels and time.Ticker.
type Limiter struct {
	tokens chan struct{}
	done   chan struct{}
}

// NewLimiter creates a rate limiter with the given rate (tokens/sec) and burst (max tokens).
func NewLimiter(rate int, burst int) *Limiter {
	l := &Limiter{
		tokens: make(chan struct{}, burst),
		done:   make(chan struct{}),
	}

	// Pre-fill burst tokens
	for range burst {
		l.tokens <- struct{}{}
	}

	// Refill goroutine
	go func() {
		ticker := time.NewTicker(time.Second / time.Duration(rate))
		defer ticker.Stop()
		for {
			select {
			case <-l.done:
				return
			case <-ticker.C:
				select {
				case l.tokens <- struct{}{}: // add token
				default: // bucket full
				}
			}
		}
	}()

	return l
}

// Wait blocks until a token is available or context is cancelled.
func (l *Limiter) Wait(ctx context.Context) error {
	select {
	case <-l.tokens:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TryAcquire attempts to get a token without blocking.
func (l *Limiter) TryAcquire() bool {
	select {
	case <-l.tokens:
		return true
	default:
		return false
	}
}

// Stop terminates the refill goroutine.
func (l *Limiter) Stop() {
	close(l.done)
}
