package memtable

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// key24/value100 are the sizes the C++ benchtool runs with, and the sizes
// cslbench/compare_test.go and the WAL benchmarks already use.
// benchSizes brackets the point where the list stops fitting in cache: at
// 500 000 entries it is a level deeper and a hop is a miss rather than a hit,
// which is where an inlined key is supposed to pay.
var benchSizes = []int{250_000, 500_000}

const (
	benchN        = 250_000
	benchKeyLen   = 24
	benchValueLen = 100
)

// benchBudget has room for benchN entries and change, so a run never straddles
// the point where a real caller would seal the memtable and the numbers stay
// comparable across benchmarks. The arena grows on demand, so the budget is no
// longer memory reserved up front — it only sizes the chunks.
const benchBudget = 128 << 20

// benchKeys pre-materialises the keys before the timer starts. The multiply is
// Fibonacci hashing, as in cslbench/compare_test.go: it scatters sequential i
// over the key space, so a fill is not an in-order append down the bottom
// layer.
func benchKeys(count int) [][]byte {
	ks := make([][]byte, count)
	for i := range ks {
		k := make([]byte, benchKeyLen)
		binary.BigEndian.PutUint64(k, uint64(i)*0x9E3779B97F4A7C15)
		binary.BigEndian.PutUint64(k[8:], uint64(i))
		ks[i] = k
	}
	return ks
}

// benchMissingKeys are keys shaped like benchKeys' but absent from it, so a
// lookup pays for a full descent and then misses.
func benchMissingKeys(count int) [][]byte {
	ks := make([][]byte, count)
	for i := range ks {
		k := make([]byte, benchKeyLen)
		binary.BigEndian.PutUint64(k, uint64(i)*0x9E3779B97F4A7C15)
		binary.BigEndian.PutUint64(k[8:], uint64(i))
		k[benchKeyLen-1] ^= 0xFF
		ks[i] = k
	}
	return ks
}

// threadCounts returns the goroutine counts to sweep: powers of two up to
// GOMAXPROCS, so the sub-benchmark names show how throughput scales.
func threadCounts() []int {
	var (
		counts []int
		nProcs = runtime.GOMAXPROCS(0)
	)
	for t := 1; t <= nProcs; t *= 2 {
		counts = append(counts, t)
	}
	if last := counts[len(counts)-1]; last != nProcs {
		counts = append(counts, nProcs)
	}
	return counts
}

func newBenchMemtable(b *testing.B) *Memtable {
	b.Helper()

	cfg := DefaultConfig()
	cfg.MemoryBudget = benchBudget

	m, err := New(cfg)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	// The arena is C memory: without this the binary holds every memtable
	// it builds until the process exits.
	b.Cleanup(m.Close)
	return m
}

// fill puts ks[start::stride] into m, so callers can split one key set across
// goroutines without handing each a contiguous run.
func fill(b *testing.B, m *Memtable, ks [][]byte, value []byte, start, stride int) {
	b.Helper()

	for i := start; i < len(ks); i += stride {
		if _, err := m.Put(ks[i], value, uint64(i), KindValue); err != nil {
			b.Fatalf("Put(key %d): %v", i, err)
		}
	}
}

// reportKeys is the throughput metric the block and cslbench benchmarks
// already report.
func reportKeys(b *testing.B, perOp int) {
	b.ReportMetric(float64(perOp)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
}

// benchFilled builds one read-only memtable of benchN entries, shared by every
// read benchmark. Never closed: the read benchmarks borrow its keys and values.
var benchFilled = sync.OnceValues(func() (*Memtable, [][]byte) { return filledOfSize(benchN) })

// filledOfSize is benchFilled at an arbitrary size, memoised per size so the
// concurrent read sweep builds each list once.
func filledOfSize(size int) (*Memtable, [][]byte) {
	filledMu.Lock()
	defer filledMu.Unlock()

	if f, ok := filled[size]; ok {
		return f.m, f.ks
	}

	cfg := DefaultConfig()
	cfg.MemoryBudget = benchBudget

	m, err := New(cfg)
	if err != nil {
		panic(err)
	}

	ks := benchKeys(size)
	value := make([]byte, benchValueLen)
	for i, k := range ks {
		if _, err := m.Put(k, value, uint64(i), KindValue); err != nil {
			panic(err)
		}
	}

	filled[size] = filledMemtable{m: m, ks: ks}
	return m, ks
}

type filledMemtable struct {
	m  *Memtable
	ks [][]byte
}

var (
	filledMu sync.Mutex
	filled   = map[int]filledMemtable{}
)

func BenchmarkPut(b *testing.B) {
	ks := benchKeys(benchN)
	value := make([]byte, benchValueLen)

	// The arena's point is that the entry bytes stop being 500k separate
	// heap objects, so collections are the number worth watching alongside
	// allocs/op.
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		b.StopTimer()
		m := newBenchMemtable(b)
		b.StartTimer()

		fill(b, m, ks, value, 0, 1)
	}

	b.StopTimer()
	runtime.ReadMemStats(&after)

	reportKeys(b, benchN)
	b.ReportMetric(float64(after.NumGC-before.NumGC)/float64(b.N), "gc/op")
}

func BenchmarkConcurrentPut(b *testing.B) {
	value := make([]byte, benchValueLen)

	for _, size := range benchSizes {
		ks := benchKeys(size)

		for _, numThreads := range threadCounts() {
			b.Run(fmt.Sprintf("items=%d/threads=%d", size, numThreads), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()

				for range b.N {
					b.StopTimer()
					m := newBenchMemtable(b)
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
				reportKeys(b, size)
			})
		}
	}
}

func BenchmarkGet(b *testing.B) {
	m, ks := benchFilled()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		for _, k := range ks {
			if _, _, found := m.Get(k); !found {
				b.Fatalf("Get(%x): not found", k)
			}
		}
	}

	b.StopTimer()
	reportKeys(b, benchN)
}

func BenchmarkConcurrentGet(b *testing.B) {
	for _, size := range benchSizes {
		m, ks := filledOfSize(size)

		for _, numThreads := range threadCounts() {
			b.Run(fmt.Sprintf("items=%d/threads=%d", size, numThreads), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()

				for range b.N {
					var wg sync.WaitGroup
					for start := range numThreads {
						wg.Add(1)
						go func() {
							defer wg.Done()
							for i := start; i < len(ks); i += numThreads {
								if _, _, found := m.Get(ks[i]); !found {
									b.Errorf("Get(key %d): not found", i)
									return
								}
							}
						}()
					}
					wg.Wait()
				}

				b.StopTimer()
				reportKeys(b, size)
			})
		}
	}
}

// BenchmarkGetMissing is the cost of a lookup that descends the whole list and
// then finds a neighbouring key instead of the one asked for — the case an SST
// read pays before it goes to the next level.
func BenchmarkGetMissing(b *testing.B) {
	m, _ := benchFilled()
	missing := benchMissingKeys(benchN)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		for _, k := range missing {
			if _, _, found := m.Get(k); found {
				b.Fatalf("Get(%x): found, want missing", k)
			}
		}
	}

	b.StopTimer()
	reportKeys(b, benchN)
}

// BenchmarkGetVersioned is what the versioned layout costs a point lookup as
// one user key piles up versions. Entry count is held at benchN across the
// cases, so only the shape of the list changes.
func BenchmarkGetVersioned(b *testing.B) {
	value := make([]byte, benchValueLen)

	for _, versions := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("versions=%d", versions), func(b *testing.B) {
			nKeys := benchN / versions
			ks := benchKeys(nKeys)

			m := newBenchMemtable(b)
			seqNr := uint64(0)
			for range versions {
				for _, k := range ks {
					if _, err := m.Put(k, value, seqNr, KindValue); err != nil {
						b.Fatalf("Put: %v", err)
					}
					seqNr++
				}
			}

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				for _, k := range ks {
					if _, _, found := m.Get(k); !found {
						b.Fatalf("Get(%x): not found", k)
					}
				}
			}

			b.StopTimer()
			reportKeys(b, nKeys)
		})
	}
}

// BenchmarkMixed is the steady state of a live memtable: mostly reads against
// a background of writes, all on the same list.
func BenchmarkMixed(b *testing.B) {
	const writePercent = 10

	m, ks := benchFilled()

	// Writes go in above every seqNr the shared memtable was filled with, so
	// they can never collide with it or with each other.
	seqNr := atomic.Uint64{}
	seqNr.Store(benchN)

	value := make([]byte, benchValueLen)

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		rng := rand.NewPCG(1, seqNr.Add(1))
		r := rand.New(rng)

		for pb.Next() {
			k := ks[r.IntN(len(ks))]
			if r.IntN(100) < writePercent {
				if _, err := m.Put(k, value, seqNr.Add(1), KindValue); err != nil {
					b.Errorf("Put: %v", err)
					return
				}
				continue
			}
			if _, _, found := m.Get(k); !found {
				b.Errorf("Get(%x): not found", k)
				return
			}
		}
	})

	b.StopTimer()
	reportKeys(b, 1)
}

// BenchmarkIterate is the ordered sweep a flush drives over every entry.
func BenchmarkIterate(b *testing.B) {
	m, _ := benchFilled()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		count := 0
		for it := m.Iterator(); it.Valid(); it.Next() {
			_, _, _ = it.KeyRef(), it.SeqNr(), it.ValueRef()
			count++
		}
		if count != benchN {
			b.Fatalf("iterated %d entries, want %d", count, benchN)
		}
	}

	b.StopTimer()
	reportKeys(b, benchN)
}

// BenchmarkIterateNewestOnly is the pass the SST writer actually runs: the
// same sweep, keeping the first occurrence of each user key and dropping the
// older versions, as _write_index does at
// ../HedgeDB/src/db/index_ops.cc:196.
func BenchmarkIterateNewestOnly(b *testing.B) {
	const versions = 4

	nKeys := benchN / versions
	ks := benchKeys(nKeys)
	value := make([]byte, benchValueLen)

	m := newBenchMemtable(b)
	seqNr := uint64(0)
	for range versions {
		for _, k := range ks {
			if _, err := m.Put(k, value, seqNr, KindValue); err != nil {
				b.Fatalf("Put: %v", err)
			}
			seqNr++
		}
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		var (
			kept    int
			prevKey []byte
		)
		for it := m.Iterator(); it.Valid(); it.Next() {
			key := it.KeyRef()
			if prevKey != nil && string(prevKey) == string(key) {
				continue
			}
			prevKey = key
			kept++
		}
		if kept != nKeys {
			b.Fatalf("kept %d user keys, want %d", kept, nKeys)
		}
	}

	b.StopTimer()
	reportKeys(b, benchN)
}
