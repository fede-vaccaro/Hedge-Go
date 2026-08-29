package wal

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
)

type benchCase struct {
	keyLen   int
	valueLen int
}

// key24/value100 are the sizes the C++ benchtool runs with
var benchCases = []benchCase{
	{16, 16},
	{24, 100},
	{32, 4096},
}

func (c benchCase) String() string {
	return fmt.Sprintf("key%d_value%d", c.keyLen, c.valueLen)
}

// The log is recycled at this size instead of growing until the disk fills up
const benchFileSizeCap = 64 << 20

func reportEntryRate(b *testing.B, entries int, entryBytes int) {
	b.Helper()

	elapsed := b.Elapsed().Seconds()
	b.ReportMetric(float64(entries)/elapsed, "entries/s")
	b.ReportMetric(float64(entries*entryBytes)/elapsed/(1<<20), "MiB/s")
}

func benchWAL(b *testing.B, nThreads int, sizeHint int64) *WAL {
	b.Helper()

	w, err := New(Config{BasePath: b.TempDir(), NThreads: nThreads, FileSizeHint: sizeHint})
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	b.Cleanup(func() {
		if err := w.Close(); err != nil {
			b.Errorf("Close: %v", err)
		}
	})
	return w
}

func BenchmarkWALAppend(b *testing.B) {
	rng := newRNG()

	for _, c := range benchCases {
		b.Run(c.String(), func(b *testing.B) {
			key := generateRandBytes(rng, c.keyLen)
			value := generateRandBytes(rng, c.valueLen)

			entryBytes := EntryLen(c.keyLen, c.valueLen)
			w := benchWAL(b, 1, min(int64(b.N)*int64(entryBytes), benchFileSizeCap))

			entriesPerReset := benchFileSizeCap / entryBytes

			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				if i > 0 && i%entriesPerReset == 0 {
					if err := w.Reset(); err != nil {
						b.Fatalf("Reset: %v", err)
					}
				}
				if err := w.Append(uint64(i), key, value); err != nil {
					b.Fatalf("Append %d: %v", i, err)
				}
			}

			b.StopTimer()
			reportEntryRate(b, b.N, entryBytes)
		})
	}
}

// BenchmarkWALSerialize isolates serializing an entry from the write syscall,
// so a regression can be pinned on one or the other
func BenchmarkWALSerialize(b *testing.B) {
	rng := newRNG()

	for _, c := range benchCases {
		b.Run(c.String(), func(b *testing.B) {
			key := generateRandBytes(rng, c.keyLen)
			value := generateRandBytes(rng, c.valueLen)

			entryBytes := EntryLen(c.keyLen, c.valueLen)
			var wf walFile
			wf.init(nil)

			var entry []byte
			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				entry = wf.encodeEntry(uint64(i), key, value)
			}

			b.StopTimer()
			if len(entry) != entryBytes {
				b.Fatalf("entry is %d bytes, want %d", len(entry), entryBytes)
			}
			reportEntryRate(b, b.N, entryBytes)
		})
	}
}

// BenchmarkWALAppendConcurrent is what the local index is for: n writer
// goroutines over a WAL of n files, from a single uncontended writer up to one
// per P. Do not reach for b.RunParallel here, it always spawns GOMAXPROCS
// goroutines whatever n says
func BenchmarkWALAppendConcurrent(b *testing.B) {
	rng := newRNG()

	c := benchCase{24, 100}
	key := generateRandBytes(rng, c.keyLen)
	value := generateRandBytes(rng, c.valueLen)
	entryBytes := EntryLen(c.keyLen, c.valueLen)

	for nWriters := 1; nWriters <= runtime.GOMAXPROCS(0); nWriters++ {
		b.Run(fmt.Sprintf("writers%d", nWriters), func(b *testing.B) {
			// The hint is per file and the appends are spread over all of them:
			// pre-allocating the whole run in each would price the writer
			// count into the benchmark
			sizeHint := min(int64(b.N)*int64(entryBytes), benchFileSizeCap) / int64(nWriters)
			w := benchWAL(b, nWriters, sizeHint)

			// Each writer recycles on its own count, so the benchmark stays off
			// a shared counter it would otherwise be measuring
			entriesPerReset := max(benchFileSizeCap/entryBytes/nWriters, 1)

			var wg sync.WaitGroup
			b.ReportAllocs()
			b.ResetTimer()

			for writer := range nWriters {
				// The remainder goes to the first few, so exactly b.N happen
				appends := b.N / nWriters
				if writer < b.N%nWriters {
					appends++
				}

				wg.Add(1)
				go func() {
					defer wg.Done()

					for i := range appends {
						if i > 0 && i%entriesPerReset == 0 {
							if err := w.Reset(); err != nil {
								b.Errorf("Reset: %v", err)
								return
							}
						}
						if err := w.Append(uint64(i), key, value); err != nil {
							b.Errorf("Append %d: %v", i, err)
							return
						}
					}
				}()
			}
			wg.Wait()

			b.StopTimer()
			reportEntryRate(b, b.N, entryBytes)
		})
	}
}

// BenchmarkLocalIndex prices the hint itself: Append pays it on top of every
// entry, so it has to stay far below the write it is steering
func BenchmarkLocalIndex(b *testing.B) {
	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			releaseLocalIndex(acquireLocalIndex())
		}
	})

	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				releaseLocalIndex(acquireLocalIndex())
			}
		})
	})
}
