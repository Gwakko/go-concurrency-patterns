package ratelimit_test

import (
	"context"
	"testing"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/ratelimit"
)

func TestWaitReturnsWhenTokenAvailable(t *testing.T) {
	l := ratelimit.NewLimiter(100, 5) // high rate, 5 burst
	defer l.Stop()

	err := l.Wait(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestTryAcquireReturnsFalseWhenEmpty(t *testing.T) {
	l := ratelimit.NewLimiter(1, 2) // 1/sec, 2 burst
	defer l.Stop()

	// Drain burst
	l.TryAcquire()
	l.TryAcquire()

	if l.TryAcquire() {
		t.Fatal("expected false when empty")
	}
}

func TestRefillsOverTime(t *testing.T) {
	l := ratelimit.NewLimiter(100, 1) // 100/sec, 1 burst
	defer l.Stop()

	// Drain
	l.TryAcquire()

	// Wait for refill
	time.Sleep(50 * time.Millisecond)

	if !l.TryAcquire() {
		t.Fatal("expected token after refill")
	}
}

func TestWaitRespectsContextCancel(t *testing.T) {
	l := ratelimit.NewLimiter(1, 1)
	defer l.Stop()

	l.TryAcquire() // drain

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := l.Wait(ctx)
	if err == nil {
		t.Fatal("expected context error")
	}
}
