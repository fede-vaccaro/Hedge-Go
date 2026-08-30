package memtable

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

const benchAllocSize = benchKeyLen + entryOverhead + benchValueLen

const benchAllocsPerThread = 5_000

func runAllocBench(b *testing.B, numThreads int, reset func(), alloc func()) {
	b.Helper()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		b.StopTimer()
		reset()
		b.StartTimer()

		var wg sync.WaitGroup
		for range numThreads {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range benchAllocsPerThread {
					alloc()
				}
			}()
		}
		wg.Wait()
	}

	b.StopTimer()
	b.ReportMetric(float64(numThreads*benchAllocsPerThread)*float64(b.N)/b.Elapsed().Seconds(), "allocs/s")
}

func BenchmarkArenaAlloc(b *testing.B) {
	for _, numThreads := range threadCounts() {
		for _, v := range []struct {
			name   string
			shards int
		}{
			{"striped", 0},
			{"single", 1},
		} {
			b.Run(fmt.Sprintf("%s/threads=%d", v.name, numThreads), func(b *testing.B) {
				var a *arena
				defer func() {
					if a != nil {
						a.close()
					}
				}()

				runAllocBench(b, numThreads,
					func() {
						if a != nil {
							a.close()
						}
						a = newArena(0, v.shards)
					},
					func() { a.Alloc(benchAllocSize) })
			})
		}

		b.Run(fmt.Sprintf("make/threads=%d", numThreads), func(b *testing.B) {
			runAllocBench(b, numThreads,
				func() {},
				func() {
					sink(make([]byte, benchAllocSize))
				})
		})
	}
}

//go:noinline
func sink(buf []byte) {
	if len(buf) == 0 {
		panic("unreachable")
	}
	sunk.Store(&buf)
}

var sunk atomic.Pointer[[]byte]

func BenchmarkPutShards(b *testing.B) {
	ks := benchKeys(benchN)
	value := make([]byte, benchValueLen)

	for _, numThreads := range threadCounts() {
		for _, v := range []struct {
			name   string
			shards int
		}{
			{"striped", 0},
			{"single", 1},
		} {
			b.Run(fmt.Sprintf("%s/threads=%d", v.name, numThreads), func(b *testing.B) {
				cfg := DefaultConfig()
				cfg.ArenaShards = v.shards

				b.ReportAllocs()
				b.ResetTimer()

				var m *Memtable
				defer func() {
					if m != nil {
						m.Close()
					}
				}()

				for range b.N {
					b.StopTimer()
					if m != nil {
						m.Close()
					}
					var err error
					if m, err = New(cfg); err != nil {
						b.Fatalf("New: %v", err)
					}
					b.StartTimer()

					var wg sync.WaitGroup
					for start := range numThreads {
						wg.Add(1)
						go func() {
							defer wg.Done()
							fill(b, m, ks, value, start, numThreads)
						}()
					}
					wg.Wait()
				}

				b.StopTimer()
				reportKeys(b, benchN)
			})
		}
	}
}
