package memtable

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"hedgedb/go/internal/db/record"
	"hedgedb/go/internal/db/wal"
)

func BenchmarkRouting(b *testing.B) {
	for _, producers := range []int{1, 8, 64} {
		for _, useWAL := range []bool{false, true} {
			for _, route := range []string{"sticky", "random"} {
				b.Run(fmt.Sprintf("producers=%d/wal=%t/%s", producers, useWAL, route), func(b *testing.B) {
					benchRouting(b, producers, useWAL, route == "sticky")
				})
			}
		}
	}
}

func benchRouting(b *testing.B, producers int, useWAL, sticky bool) {
	const n = 4
	var log *wal.WAL
	if useWAL {
		var err error
		log, err = wal.New(wal.Config{BasePath: b.TempDir(), NThreads: n})
		if err != nil {
			b.Fatal(err)
		}
		defer log.Close()
	}
	var seq sequence
	var writes [n]uint64
	w := newWriters(n, 8, 32, func(i int, entries []record.Entry, _ bool) error {
		first, err := seq.reserve(uint64(len(entries)))
		if err != nil || log == nil {
			return err
		}
		writes[i]++
		return log.AppendBatch(i, first, entries, false)
	})
	defer w.close()
	e := record.Entry{Key: make([]byte, 24), Value: make([]byte, 100), Kind: KindValue}
	latencies := make([]time.Duration, b.N)
	fallbacks := make([]int, producers)
	var wg sync.WaitGroup
	b.ReportAllocs()
	b.ResetTimer()
	for p := range producers {
		wg.Go(func() {
			var misses int
			for i := p; i < b.N; i += producers {
				start := time.Now()
				r := request{entry: e, done: make(chan error, 1)}
				var fallback bool
				var err error
				if sticky {
					hint := w.hints.Get().(*int)
					fallback, err = w.send(b.Context(), r, hint)
					w.hints.Put(hint)
				} else {
					idx := rand.IntN(n)
					fallback, err = w.send(b.Context(), r, &idx)
				}
				if err == nil {
					err = <-r.done
				}
				if err != nil {
					b.Error(err)
					return
				}
				latencies[i] = time.Since(start)
				if fallback {
					misses++
				}
			}
			fallbacks[p] = misses
		})
	}
	wg.Wait()
	b.StopTimer()
	slices.Sort(latencies)
	var total int
	for _, count := range fallbacks {
		total += count
	}
	b.ReportMetric(float64(total)*100/float64(b.N), "fallback-%")
	b.ReportMetric(float64(latencies[(b.N-1)*99/100].Nanoseconds()), "p99-ns")
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "records/s")
	if useWAL {
		var calls uint64
		for _, count := range writes {
			calls += count
		}
		b.ReportMetric(float64(b.N)/float64(calls), "records/write")
	}
}
