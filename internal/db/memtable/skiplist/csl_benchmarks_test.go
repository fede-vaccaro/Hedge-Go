package csl

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
)

// threadCounts returns the goroutine counts to benchmark: powers of two from
// 1 up to nProcs*4, to show how throughput scales past the core count.
func threadCounts(nProcs int) []int {
	var counts []int
	for t := 1; t <= nProcs*4; t *= 2 {
		counts = append(counts, t)
	}
	return counts
}

func BenchmarkAdd(b *testing.B) {
	sizes := []int{10_000, 100_000, 250_000, 500_000, 1_000_000}

	for _, size := range sizes {
		b.Run(fmt.Sprintf("n=%d", size), func(b *testing.B) {
			// Pre-generate the values so key generation isn't timed.
			values := make([]KeyType, size)
			for i := range values {
				values[i] = KeyType(rand.Int64())
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s := NewConcurrentSkipList[KeyType, struct{}](0.5)
				for _, v := range values {
					s.Add(v, struct{}{})
				}
			}
			b.StopTimer()

			// Report throughput and per-insertion latency.
			totalOps := float64(size) * float64(b.N)
			elapsedSeconds := b.Elapsed().Seconds()
			b.ReportMetric(totalOps/elapsedSeconds, "ops/s")
			b.ReportMetric(elapsedSeconds*1e9/totalOps, "ns/op")
		})
	}
}

func BenchmarkConcurrentAdd(b *testing.B) {
	// sizes := []int{10_000, 100_000, 500_000, 1_000_000}
	sizes := []int{250_000}
	nProcs := runtime.GOMAXPROCS(0)

	for _, size := range sizes {
		// Pre-generate the values so key generation isn't timed.
		values := make([]KeyType, size)
		for i := range values {
			values[i] = KeyType(rand.Int64())
		}

		for _, numThreads := range threadCounts(nProcs) {
			b.Run(fmt.Sprintf("n=%d/threads=%d", size, numThreads), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					s := NewConcurrentSkipList[KeyType, struct{}](0.5)
					var wg sync.WaitGroup
					for p := 0; p < numThreads; p++ {
						wg.Add(1)
						go func(start int) {
							defer wg.Done()
							// Each goroutine takes a strided slice of the values.
							for j := start; j < len(values); j += numThreads {
								s.Add(values[j], struct{}{})
							}
						}(p)
					}
					wg.Wait()
				}
				b.StopTimer()

				// Report throughput and per-insertion latency.
				totalOps := float64(size) * float64(b.N)
				elapsedSeconds := b.Elapsed().Seconds()
				b.ReportMetric(totalOps/elapsedSeconds, "ops/s")
				b.ReportMetric(elapsedSeconds*1e9/totalOps, "ns/op")
			})
		}
	}
}

func BenchmarkConcurrentContains(b *testing.B) {
	sizes := []int{10_000, 100_000, 250_000, 500_000, 1_000_000}
	nProcs := runtime.GOMAXPROCS(0)

	for _, size := range sizes {
		// Pre-generate the values so key generation isn't timed.
		values := make([]KeyType, size)
		for i := range values {
			values[i] = KeyType(rand.Int64())
		}

		// Fill the skip list once; Contains only reads it, so it can be shared.
		s := NewConcurrentSkipList[KeyType, struct{}](0.5)
		for _, v := range values {
			s.Add(v, struct{}{})
		}

		for _, numThreads := range threadCounts(nProcs) {
			b.Run(fmt.Sprintf("n=%d/threads=%d", size, numThreads), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var wg sync.WaitGroup
					for p := 0; p < numThreads; p++ {
						wg.Add(1)
						go func(start int) {
							defer wg.Done()
							// Each goroutine looks up a strided slice of the values.
							for j := start; j < len(values); j += numThreads {
								_, _ = s.Get(values[j])
							}
						}(p)
					}
					wg.Wait()
				}
				b.StopTimer()

				// Report throughput and per-lookup latency.
				totalOps := float64(size) * float64(b.N)
				elapsedSeconds := b.Elapsed().Seconds()
				b.ReportMetric(totalOps/elapsedSeconds, "ops/s")
				b.ReportMetric(elapsedSeconds*1e9/totalOps, "ns/op")
			})
		}
	}
}
