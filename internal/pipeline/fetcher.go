package pipeline

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"

	"github.com/gwakko/go-concurrency-patterns/internal/ratelimit"
	"github.com/gwakko/go-concurrency-patterns/internal/stats"
)

// FetchResult holds the result of fetching a single URL.
type FetchResult struct {
	URL    string
	Body   []byte
	Status int
	Err    error
}

// Fetcher fetches URLs concurrently with rate limiting and buffer pooling.
type Fetcher struct {
	client   *http.Client
	initOnce sync.Once   // lazy init for HTTP client
	bufPool  sync.Pool   // reuse byte buffers
	limiter  *ratelimit.Limiter
	stats    *stats.Stats
}

func NewFetcher(limiter *ratelimit.Limiter, s *stats.Stats) *Fetcher {
	return &Fetcher{
		limiter: limiter,
		stats:   s,
		bufPool: sync.Pool{
			New: func() any { return new(bytes.Buffer) },
		},
	}
}

func (f *Fetcher) initClient() {
	f.initOnce.Do(func() {
		f.client = &http.Client{Timeout: 0} // timeout via context
	})
}

// Fetch retrieves a single URL with rate limiting.
func (f *Fetcher) Fetch(ctx context.Context, url string) FetchResult {
	f.initClient()

	// Rate limit
	if err := f.limiter.Wait(ctx); err != nil {
		return FetchResult{URL: url, Err: fmt.Errorf("fetcher.Fetch: rate limit: %w", err)}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		f.stats.IncrErrors()
		return FetchResult{URL: url, Err: fmt.Errorf("fetcher.Fetch: build request: %w", err)}
	}

	resp, err := f.client.Do(req)
	if err != nil {
		f.stats.IncrErrors()
		return FetchResult{URL: url, Err: fmt.Errorf("fetcher.Fetch: http call: %w", err)}
	}
	defer resp.Body.Close()

	// Reuse buffer from pool
	buf := f.bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer f.bufPool.Put(buf)

	if _, err := io.Copy(buf, resp.Body); err != nil {
		f.stats.IncrErrors()
		return FetchResult{URL: url, Status: resp.StatusCode, Err: fmt.Errorf("fetcher.Fetch: read body: %w", err)}
	}

	f.stats.IncrFetched()
	body := make([]byte, buf.Len())
	copy(body, buf.Bytes())

	return FetchResult{URL: url, Body: body, Status: resp.StatusCode}
}

// FetchAll spawns worker goroutines to fetch URLs from the input channel.
func (f *Fetcher) FetchAll(ctx context.Context, urls <-chan string, workers int) <-chan FetchResult {
	results := make(chan FetchResult, workers)
	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for url := range urls {
				select {
				case <-ctx.Done():
					return
				default:
				}
				results <- f.Fetch(ctx, url)
			}
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	return results
}
