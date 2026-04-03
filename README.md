# Go Concurrency Patterns

Comprehensive Go concurrency showcase — a concurrent web scraper pipeline demonstrating every major concurrency pattern, pitfall, and best practice in a real working application.

## What This Demonstrates

### Channel Patterns
| Pattern | File | Purpose |
|---------|------|---------|
| Fan-Out (round-robin) | `internal/broker/fanout.go` | Distribute work to N workers |
| Fan-In (merge) | `internal/broker/fanout.go` | Collect results from N channels into one |
| Tee (split) | `internal/broker/tee.go` | Duplicate stream to two consumers |
| Bridge (flatten) | `internal/broker/bridge.go` | Flatten channel-of-channels |
| Or-Done | `internal/broker/merge.go` | Context-aware channel reads |
| Or (first-close) | `internal/broker/merge.go` | Combine cancellation signals |

### Goroutine Patterns
| Pattern | File | Purpose |
|---------|------|---------|
| Worker Pool | `internal/pool/pool.go` | Bounded parallelism with errgroup + semaphore |
| Pipeline Stages | `internal/pipeline/` | Fetch → Transform → Aggregate |
| Heartbeat | `internal/monitor/heartbeat.go` | Goroutine liveness monitoring |
| Leak Detector | `internal/monitor/leak_detector.go` | Test helper for goroutine leak detection |

### Sync Primitives
| Primitive | File | Usage |
|-----------|------|-------|
| `sync.WaitGroup` | `internal/pool/pool.go` | Wait for worker group |
| `sync.Once` | `internal/pipeline/fetcher.go` | Lazy HTTP client init |
| `sync.Pool` | `internal/pipeline/fetcher.go` | Buffer reuse |
| `sync.RWMutex` | `internal/safemap/mutex_map.go` | Thread-safe map |
| `sync.Map` | `internal/safemap/sync_map.go` | Read-heavy concurrent map |
| `sync.Cond` | `internal/pipeline/cond_queue.go` | Producer/consumer signaling |

### Atomic Operations
| Type | File | Usage |
|------|------|-------|
| `atomic.Int64` | `internal/stats/counters.go` | Lock-free counters |
| `atomic.Bool` | `internal/stats/counters.go` | Shutdown flag |
| `atomic.Pointer` + CAS | `internal/stats/counters.go` | Optimistic snapshot updates |

### Context Patterns
| Pattern | File |
|---------|------|
| `signal.NotifyContext` (SIGINT/SIGTERM) | `cmd/pipeline/main.go` |
| `context.WithTimeout` (pipeline deadline) | `cmd/pipeline/main.go` |
| `context.AfterFunc` (cleanup callback) | `cmd/pipeline/main.go` |
| `ctx.Done()` in loops | `internal/pipeline/fetcher.go` |

### Rate Limiting
| Approach | File |
|----------|------|
| Token bucket via channels + `time.Ticker` | `internal/ratelimit/limiter.go` |
| Blocking `Wait(ctx)` | Rate limiter |
| Non-blocking `TryAcquire()` | Rate limiter |

### Pitfall Examples (with fixes)
| Pitfall | File |
|---------|------|
| Goroutine leak (blocked channel) | `examples/goroutine_leak_test.go` |
| Deadlock (circular channel wait) | `examples/deadlock_test.go` |
| Race condition (concurrent map write) | `examples/race_condition_test.go` |
| Closure capture in loop | `examples/closure_trap_test.go` |
| Slow consumer blocking pipeline | `examples/slow_consumer_test.go` |

## Quick Start

```bash
# Run the pipeline
go run ./cmd/pipeline

# Run all tests
go test ./...

# Run with race detector
go test -race ./...

# Run benchmarks (MutexMap vs SyncMap)
go test -bench=. ./internal/safemap/
```

## Project Structure

```
cmd/pipeline/           # Application entry point (context, graceful shutdown)
internal/
├── pool/               # Generic worker pool (errgroup + semaphore)
├── pipeline/           # Pipeline stages (fetcher, transformer, aggregator)
│   └── cond_queue.go   # sync.Cond producer/consumer queue
├── broker/             # Channel patterns (fan-out, fan-in, tee, bridge, or-done)
├── ratelimit/          # Token bucket via channels
├── safemap/            # Map comparison (MutexMap vs SyncMap + benchmarks)
├── monitor/            # Heartbeat + goroutine leak detector
└── stats/              # Atomic counters (Int64, Bool, Pointer CAS)
examples/               # Concurrency pitfalls with fixes
```

## Pipeline Flow

```
URLs → [Rate Limiter] → [Fetcher Workers ×5] → [Transformer] → [Aggregator] → Summary
         channel            sync.Pool             select with        fan-in
         token bucket       sync.Once             nil channel        or-done
                            ctx.Done()            timeout
```

## Testing

```bash
go test ./...                          # 32 tests
go test -race ./...                    # race detector
go test -bench=. ./internal/safemap/   # map benchmarks
go test -v ./examples/                 # pitfall demonstrations
```
