package safemap_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/gwakko/go-concurrency-patterns/internal/safemap"
)

// BenchmarkReadHeavy compares read-heavy workload (90% reads, 10% writes).
func BenchmarkReadHeavy(b *testing.B) {
	for _, goroutines := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("MutexMap/g=%d", goroutines), func(b *testing.B) {
			m := safemap.NewMutexMap[int, int]()
			for i := range 1000 {
				m.Set(i, i)
			}
			benchReadHeavyMutex(b, m, goroutines)
		})
		b.Run(fmt.Sprintf("SyncMap/g=%d", goroutines), func(b *testing.B) {
			m := safemap.NewSyncMap[int, int]()
			for i := range 1000 {
				m.Set(i, i)
			}
			benchReadHeavySyncMap(b, m, goroutines)
		})
	}
}

func benchReadHeavyMutex(b *testing.B, m *safemap.MutexMap[int, int], goroutines int) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if i%10 == 0 {
				m.Set(i%1000, i)
			} else {
				m.Get(i % 1000)
			}
			i++
		}
	})
}

func benchReadHeavySyncMap(b *testing.B, m *safemap.SyncMap[int, int], goroutines int) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if i%10 == 0 {
				m.Set(i%1000, i)
			} else {
				m.Get(i % 1000)
			}
			i++
		}
	})
}

// BenchmarkWriteHeavy compares write-heavy workload (50% reads, 50% writes).
func BenchmarkWriteHeavy(b *testing.B) {
	for _, goroutines := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("MutexMap/g=%d", goroutines), func(b *testing.B) {
			m := safemap.NewMutexMap[int, int]()
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					if i%2 == 0 {
						m.Set(i%1000, i)
					} else {
						m.Get(i % 1000)
					}
					i++
				}
			})
		})
		b.Run(fmt.Sprintf("SyncMap/g=%d", goroutines), func(b *testing.B) {
			m := safemap.NewSyncMap[int, int]()
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					if i%2 == 0 {
						m.Set(i%1000, i)
					} else {
						m.Get(i % 1000)
					}
					i++
				}
			})
		})
	}
}

// BenchmarkPlainMapBaseline shows single-threaded performance of plain map (swiss map in Go 1.24+).
func BenchmarkPlainMapBaseline(b *testing.B) {
	m := make(map[int]int, 1000)
	for i := range 1000 {
		m[i] = i
	}
	var mu sync.RWMutex

	b.Run("WithRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			if i%10 == 0 {
				mu.Lock()
				m[i%1000] = i
				mu.Unlock()
			} else {
				mu.RLock()
				_ = m[i%1000]
				mu.RUnlock()
			}
		}
	})
}
