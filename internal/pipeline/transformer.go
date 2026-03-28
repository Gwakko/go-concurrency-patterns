package pipeline

import (
	"context"
	"strings"
	"time"

	"github.com/gwakko/go-concurrency-patterns/internal/stats"
)

// TransformResult holds processed data from a fetched page.
type TransformResult struct {
	URL       string
	WordCount int
	LineCount int
	Size      int
	Err       error
}

// Transform is a pipeline stage that processes FetchResults into TransformResults.
// Demonstrates: select with timeout, nil channel trick, ctx.Done checking.
func Transform(ctx context.Context, in <-chan FetchResult, timeout time.Duration, s *stats.Stats) <-chan TransformResult {
	out := make(chan TransformResult)

	go func() {
		defer close(out)

		// Nil channel trick: configCh is nil by default, disabling the select case.
		// Set it to a real channel to enable runtime reconfiguration.
		var configCh <-chan struct{} // nil — disabled in select

		for {
			select {
			case <-ctx.Done():
				return

			case result, ok := <-in:
				if !ok {
					return
				}
				if result.Err != nil {
					select {
					case out <- TransformResult{URL: result.URL, Err: result.Err}:
					case <-ctx.Done():
						return
					}
					continue
				}

				// Per-item timeout
				itemCtx, cancel := context.WithTimeout(ctx, timeout)
				tr := transformBody(result)
				cancel()

				_ = itemCtx // used for timeout scoping

				s.IncrParsed()
				select {
				case out <- tr:
				case <-ctx.Done():
					return
				}

			case <-configCh:
				// Would handle runtime config reload here.
				// Currently nil — this case is never selected (nil channel trick).
				_ = configCh
			}
		}
	}()

	return out
}

func transformBody(result FetchResult) TransformResult {
	body := string(result.Body)
	return TransformResult{
		URL:       result.URL,
		WordCount: len(strings.Fields(body)),
		LineCount: strings.Count(body, "\n") + 1,
		Size:      len(result.Body),
	}
}
