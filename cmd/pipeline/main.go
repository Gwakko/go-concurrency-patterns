package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/pipeline"
	"github.com/gwakko/go-concurrency-patterns/internal/ratelimit"
	"github.com/gwakko/go-concurrency-patterns/internal/stats"
)

var seedURLs = []string{
	"https://go.dev",
	"https://pkg.go.dev",
	"https://go.dev/doc",
	"https://go.dev/blog",
	"https://go.dev/play",
	"https://github.com",
	"https://github.com/golang/go",
	"https://news.ycombinator.com",
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// 1. Context: signal-based cancellation + timeout
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	ctx, timeoutCancel := context.WithTimeout(ctx, 30*time.Second)
	defer timeoutCancel()

	// Register cleanup callback (Go 1.21+)
	context.AfterFunc(ctx, func() {
		slog.Info("pipeline context cancelled, starting cleanup...")
	})

	// 2. Create components
	s := stats.New()
	limiter := ratelimit.NewLimiter(10, 20) // 10 req/s, burst 20
	defer limiter.Stop()

	fetcher := pipeline.NewFetcher(limiter, s)

	// 3. Feed URLs into channel
	urls := make(chan string, len(seedURLs))
	go func() {
		defer close(urls)
		for _, u := range seedURLs {
			select {
			case urls <- u:
			case <-ctx.Done():
				return
			}
		}
	}()

	slog.Info("pipeline starting", "urls", len(seedURLs), "workers", 5)

	// 4. Pipeline: fetch → transform → aggregate
	fetchResults := fetcher.FetchAll(ctx, urls, 5)
	transformResults := pipeline.Transform(ctx, fetchResults, 5*time.Second, s)
	summary := pipeline.Aggregate(ctx, transformResults)

	// 5. Update atomic snapshot
	s.UpdateSnapshot()

	// 6. Report
	slog.Info("pipeline complete",
		"pages", summary.TotalPages,
		"words", summary.TotalWords,
		"lines", summary.TotalLines,
		"bytes", summary.TotalBytes,
		"errors", summary.Errors,
		"duration", summary.Duration.String(),
		"stats", s.Current(),
	)
}
