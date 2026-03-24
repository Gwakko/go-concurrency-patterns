package monitor_test

import (
	"context"
	"testing"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/monitor"
)

func TestHeartbeatsArrive(t *testing.T) {
	ctx := context.Background()
	heartbeat, results := monitor.DoWorkWithHeartbeat(ctx, 50*time.Millisecond, func(_ context.Context) (int, error) {
		time.Sleep(200 * time.Millisecond)
		return 42, nil
	})

	beats := 0
	timeout := time.After(time.Second)
loop:
	for {
		select {
		case _, ok := <-heartbeat:
			if !ok {
				break loop
			}
			beats++
		case <-timeout:
			t.Fatal("timed out waiting for heartbeats")
		}
	}

	if beats < 2 {
		t.Errorf("expected at least 2 heartbeats, got %d", beats)
	}

	r := <-results
	if r.Err != nil {
		t.Fatalf("unexpected error: %v", r.Err)
	}
	if r.Value != 42 {
		t.Errorf("expected 42, got %d", r.Value)
	}
}

func TestHeartbeatStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	heartbeat, results := monitor.DoWorkWithHeartbeat(ctx, 50*time.Millisecond, func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	})

	// Wait for at least one heartbeat
	<-heartbeat
	cancel()

	r := <-results
	if r.Err != context.Canceled {
		t.Errorf("expected context.Canceled, got %v", r.Err)
	}
}
