package pipeline

import (
	"context"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/broker"
)

// Summary holds aggregated pipeline results.
type Summary struct {
	TotalPages int           `json:"total_pages"`
	TotalWords int           `json:"total_words"`
	TotalLines int           `json:"total_lines"`
	TotalBytes int           `json:"total_bytes"`
	Errors     int           `json:"errors"`
	Duration   time.Duration `json:"duration"`
}

// Aggregate collects TransformResults from one or more channels using fan-in and or-done.
func Aggregate(ctx context.Context, results ...<-chan TransformResult) Summary {
	start := time.Now()
	var summary Summary

	// Fan-in multiple result channels into one using or-done for safe reads
	merged := broker.FanIn(ctx, results...)

	for r := range broker.OrDone(ctx, merged) {
		if r.Err != nil {
			summary.Errors++
			continue
		}
		summary.TotalPages++
		summary.TotalWords += r.WordCount
		summary.TotalLines += r.LineCount
		summary.TotalBytes += r.Size
	}

	summary.Duration = time.Since(start)
	return summary
}
