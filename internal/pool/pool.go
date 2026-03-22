package pool

import (
	"context"
	"sync"

	"golang.org/x/sync/errgroup"
)

// Result wraps a value with an optional error.
type Result[T any] struct {
	Value T
	Err   error
}

// Pool manages a bounded set of concurrent workers using errgroup and a channel-based semaphore.
type Pool[T any] struct {
	sem     chan struct{}
	mu      sync.Mutex
	results []Result[T]
	g       *errgroup.Group
	ctx     context.Context
}

// New creates a pool with the given max concurrency.
func New[T any](ctx context.Context, workers int) *Pool[T] {
	g, gctx := errgroup.WithContext(ctx)
	return &Pool[T]{
		sem: make(chan struct{}, workers),
		g:   g,
		ctx: gctx,
	}
}

// Submit adds a task that returns a value. Blocks if all worker slots are occupied.
func (p *Pool[T]) Submit(fn func(ctx context.Context) (T, error)) {
	p.g.Go(func() error {
		// Acquire semaphore slot
		select {
		case p.sem <- struct{}{}:
		case <-p.ctx.Done():
			return p.ctx.Err()
		}
		defer func() { <-p.sem }()

		val, err := fn(p.ctx)
		p.mu.Lock()
		p.results = append(p.results, Result[T]{Value: val, Err: err})
		p.mu.Unlock()
		return err
	})
}

// Go adds a task that only returns an error. Blocks if all worker slots are occupied.
func (p *Pool[T]) Go(fn func(ctx context.Context) error) {
	p.g.Go(func() error {
		select {
		case p.sem <- struct{}{}:
		case <-p.ctx.Done():
			return p.ctx.Err()
		}
		defer func() { <-p.sem }()
		return fn(p.ctx)
	})
}

// Wait blocks until all submitted tasks complete. Returns collected results and the first error.
func (p *Pool[T]) Wait() ([]Result[T], error) {
	err := p.g.Wait()
	return p.results, err
}
