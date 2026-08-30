package memtable

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// These benchmarks measure the hand-out on its own, because in a full Put it is
// buried under the skiplist descent, which costs far more than any allocator.
//
// Three variants, same work, same shape, so their ns/op compare directly:
//
//   - striped: one shard per P, what the memtable uses.
//   - single: one shard for everyone. Every writer CASes the same line, and
//     entries from different cores share cache lines.
//   - make: one heap allocation per entry, which is what Put did before the
//     arena — and memory the collector has to sweep.
//
//	go test ./internal/db/memtable -run XXX -bench ArenaAlloc -cpu=1,4,12,24

// benchAllocSize is one entry's worth of hand-out: a 24-byte key, the tag byte
// and a 100-byte value, the sizes the C++ benchtool runs with.
const benchAllocSize = benchKeyLen + entryOverhead + benchValueLen

// benchAllocsPerThread is how many hand-outs each goroutine takes per
// iteration.
const benchAllocsPerThread = 5_000

// benchArenaBudget builds the arena from a budget rather than a chunk size,
// because the budget sets the flush quantum too, and a quantum from an
// artificially small chunk would measure a contention no real memtable sees.
//
// It is sized so one thread's whole run fits in one chunk: otherwise the
// benchmark measures chunk swaps instead of hand-outs.
func benchArenaBudget() int64 {
	perThread := int64(benchAllocsPerThread*benchAllocSize) + cacheLineSize
	return max(perThread, minChunkSize) * int64(defaultArenaShards())
}

// runAllocBench drives numThreads goroutines through alloc. reset runs with the
// timer stopped before every iteration, since a bump pointer cannot be rewound,
// and is where the previous iteration's arena is freed.
func runAllocBench(b *testing.B, numThreads int, reset func(), alloc func() bool) {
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
					if !alloc() {
						b.Error("alloc failed, the arena is sized to fit")
						return
					}
				}
			}()
		}
		wg.Wait()
	}

	b.StopTimer()
	b.ReportMetric(float64(numThreads*benchAllocsPerThread)*float64(b.N)/b.Elapsed().Seconds(), "allocs/s")
}

func BenchmarkArenaAlloc(b *testing.B) {
	budget := benchArenaBudget()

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
						a = newArena(budget, v.shards)
					},
					func() bool {
						buf, _ := a.alloc(benchAllocSize)
						return buf != nil
					})
			})
		}

		// The baseline: what Put did before the arena.
		b.Run(fmt.Sprintf("make/threads=%d", numThreads), func(b *testing.B) {
			runAllocBench(b, numThreads,
				func() {},
				func() bool {
					// Kept alive to the end of the iteration,
					// as an entry would be, so this pays for
					// real heap growth and not just a stack
					// slot.
					sink(make([]byte, benchAllocSize))
					return true
				})
		})
	}
}

// sink keeps a buffer from being optimised away or stack-allocated.
//
//go:noinline
func sink(buf []byte) {
	if len(buf) == 0 {
		panic("unreachable")
	}
	sunk.Store(&buf)
}

var sunk atomic.Pointer[[]byte]

// BenchmarkPutShards is the end-to-end question striping was meant to answer:
// what the shard count is worth once the skiplist descent is in the picture too.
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
				cfg.MemoryBudget = benchBudget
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
