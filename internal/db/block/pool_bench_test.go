package block

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// Buffer recycling for the flush and compaction paths: every block-sized buffer
// that gets encoded, shipped and dropped is a 4 KiB allocation the garbage
// collector has to chase. The classic Go answer is the *leaky buffer* (Effective
// Go): a buffered channel used as a free list, which hands out a buffer when it
// holds one, allocates when it is empty, and drops — leaks — the buffer on the
// way back in when it is full.
//
// The benchmarks below measure one full cycle per iteration: get a buffer, work
// on it, put it back. They answer two questions:
//
//   - how the channel behaves when many goroutines hammer it at once, and how
//     much its capacity relative to that number matters (BenchmarkLeakyBuffer);
//   - whether it is worth anything over sync.Pool, a mutex-guarded free list, or
//     just letting the allocator do its job (BenchmarkBufferPools).
//
// Two custom metrics say how well the free list is doing its job: "miss/op"
// counts gets that found it empty and had to allocate, "leak/op" counts puts
// that found it full and dropped the buffer on the floor. Both are 0 for a free
// list that is big enough, and climb towards 1 as it starves.
//
// Every free list here is sized off GOMAXPROCS, so -cpu sweeps the contention:
//
//	go test ./internal/db/block -run XXX -bench LeakyBuffer -cpu=1,4,12,24

// bufSize is the pooled object: one block buffer, the thing NewEncoderWithBuf
// expects. It is a var, not a const: with a constant size the compiler proves
// the buffer does not escape and puts it on the stack, and the "make" baseline
// then measures nothing at all.
var bufSize = 4 * 1024

// holdSizes is how many bytes of the buffer a cycle touches, i.e. how long the
// buffer stays checked out. 0 measures the free list on its own; the larger
// values are what decide whether it can keep up with its users.
var holdSizes = []int{0, 256, 4 * 1024}

// parallelisms are goroutines per P: 1 just saturates the CPUs, the larger ones
// oversubscribe them, which is where a free list either holds up or collapses
var parallelisms = []int{1, 4, 16}

// capMultipliers size the free list in multiples of GOMAXPROCS, since that (not
// an absolute count) is what decides whether a get finds anything. 0 is the
// degenerate single-slot list.
var capMultipliers = []int{0, 1, 4}

// leakyBuffer is the free list itself: a buffered channel and nothing else
type leakyBuffer struct {
	free chan []byte
	size int
}

func newLeakyBuffer(capacity, size int) *leakyBuffer {
	return &leakyBuffer{free: make(chan []byte, capacity), size: size}
}

// get returns a buffer and whether it came from the free list
func (l *leakyBuffer) get() ([]byte, bool) {
	select {
	case buf := <-l.free:
		return buf, true
	default:
		return make([]byte, l.size), false
	}
}

// put offers a buffer back and reports whether the free list took it. A full
// channel drops the buffer: that is the leak the name refers to.
func (l *leakyBuffer) put(buf []byte) bool {
	select {
	case l.free <- buf:
		return true
	default:
		return false
	}
}

// prefill saturates the free list so the benchmark measures the steady state
// rather than the warm-up
func (l *leakyBuffer) prefill() {
	for l.put(make([]byte, l.size)) {
	}
}

// mutexPool is the same free list written the other obvious way: a slice behind
// a mutex, bounded so it leaks under the same conditions the channel does
type mutexPool struct {
	mu   sync.Mutex
	free [][]byte
	cap  int
	size int
}

func newMutexPool(capacity, size int) *mutexPool {
	return &mutexPool{free: make([][]byte, 0, capacity), cap: capacity, size: size}
}

// prefill saturates the free list, like leakyBuffer.prefill
func (m *mutexPool) prefill() {
	for m.put(make([]byte, m.size)) {
	}
}

func (m *mutexPool) get() ([]byte, bool) {
	m.mu.Lock()
	if n := len(m.free); n > 0 {
		buf := m.free[n-1]
		m.free = m.free[:n-1]
		m.mu.Unlock()
		return buf, true
	}
	m.mu.Unlock()
	return make([]byte, m.size), false
}

func (m *mutexPool) put(buf []byte) bool {
	m.mu.Lock()
	if len(m.free) == m.cap {
		m.mu.Unlock()
		return false
	}
	m.free = append(m.free, buf)
	m.mu.Unlock()
	return true
}

// touch writes n bytes spread over the whole buffer, so the work per cycle is
// proportional to n and the compiler cannot elide it
func touch(buf []byte, n int) byte {
	if n == 0 {
		return 0
	}
	stride := len(buf) / n
	if stride == 0 {
		stride = 1
	}
	var acc byte
	for i := 0; i < len(buf); i += stride {
		buf[i]++
		acc += buf[i]
	}
	return acc
}

var byteSink atomic.Uint64

// cycleStats accumulates per-goroutine counters, folded into the shared totals
// once per goroutine: touching an atomic every iteration would measure the
// counter's contention instead of the pool's
type cycleStats struct {
	misses uint64
	leaks  uint64
	work   uint64
}

func (s *cycleStats) flush(misses, leaks *atomic.Uint64) {
	misses.Add(s.misses)
	leaks.Add(s.leaks)
	byteSink.Add(s.work)
}

func reportCycles(b *testing.B, misses, leaks uint64) {
	b.Helper()

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds()/1e6, "Mcycle/s")
	b.ReportMetric(float64(misses)/float64(b.N), "miss/op")
	b.ReportMetric(float64(leaks)/float64(b.N), "leak/op")
}

// poolCapacity turns a GOMAXPROCS multiplier into a free list capacity
func poolCapacity(mul int) int {
	if mul == 0 {
		return 1
	}
	return mul * runtime.GOMAXPROCS(0)
}

func capName(mul int) string {
	if mul == 0 {
		return "1"
	}
	return fmt.Sprintf("%dP", mul)
}

// BenchmarkLeakyBuffer sweeps the channel capacity against the number of
// goroutines contending for it, at three different hold times
func BenchmarkLeakyBuffer(b *testing.B) {
	for _, hold := range holdSizes {
		for _, mul := range capMultipliers {
			for _, par := range parallelisms {
				name := fmt.Sprintf("hold%d/cap%s/par%d", hold, capName(mul), par)

				b.Run(name, func(b *testing.B) {
					l := newLeakyBuffer(poolCapacity(mul), bufSize)
					l.prefill()

					var misses, leaks atomic.Uint64

					b.SetParallelism(par)
					b.ReportAllocs()
					b.ResetTimer()

					b.RunParallel(func(pb *testing.PB) {
						var s cycleStats
						for pb.Next() {
							buf, hit := l.get()
							if !hit {
								s.misses++
							}
							s.work += uint64(touch(buf, hold))
							if !l.put(buf) {
								s.leaks++
							}
						}
						s.flush(&misses, &leaks)
					})

					b.StopTimer()
					reportCycles(b, misses.Load(), leaks.Load())
				})
			}
		}
	}
}

// BenchmarkBufferPools runs the same get/work/put cycle through the four
// options, with each bounded free list sized at one buffer per P. Every variant
// goes through the same closure, so they all pay the same indirection: the
// numbers here are for comparing the pools with each other, while
// BenchmarkLeakyBuffer above measures the channel without that overhead.
func BenchmarkBufferPools(b *testing.B) {
	// a cycle gets a buffer, touches hold bytes of it, puts it back, and
	// reports whether it had to allocate and whether the buffer was dropped
	type cycle func(hold int, s *cycleStats)

	// newMisses is for pools that can only count a miss out of band, i.e.
	// sync.Pool inside its New; the others count in the cycle itself
	pools := []struct {
		name string
		make func(newMisses *atomic.Uint64) cycle
	}{
		{"leaky_chan", func(*atomic.Uint64) cycle {
			l := newLeakyBuffer(poolCapacity(1), bufSize)
			l.prefill()
			return func(hold int, s *cycleStats) {
				buf, hit := l.get()
				if !hit {
					s.misses++
				}
				s.work += uint64(touch(buf, hold))
				if !l.put(buf) {
					s.leaks++
				}
			}
		}},
		{"mutex_slice", func(*atomic.Uint64) cycle {
			m := newMutexPool(poolCapacity(1), bufSize)
			m.prefill()
			return func(hold int, s *cycleStats) {
				buf, hit := m.get()
				if !hit {
					s.misses++
				}
				s.work += uint64(touch(buf, hold))
				if !m.put(buf) {
					s.leaks++
				}
			}
		}},
		{"sync_pool", func(newMisses *atomic.Uint64) cycle {
			// sync.Pool is unbounded and never refuses a Put, so it cannot
			// leak by this definition; a miss is a Get that had to run New,
			// which is rare enough for the atomic to stay out of the way.
			// Putting a []byte costs one 24 B allocation per cycle: the slice
			// header has to be boxed into the any that Put takes.
			p := sync.Pool{New: func() any {
				newMisses.Add(1)
				return make([]byte, bufSize)
			}}
			return func(hold int, s *cycleStats) {
				buf := p.Get().([]byte)
				s.work += uint64(touch(buf, hold))
				p.Put(buf)
			}
		}},
		{"sync_pool_ptr", func(newMisses *atomic.Uint64) cycle {
			// the same pool holding *[]byte, the usual fix for that boxing:
			// the pointer goes into the interface word directly
			p := sync.Pool{New: func() any {
				newMisses.Add(1)
				buf := make([]byte, bufSize)
				return &buf
			}}
			return func(hold int, s *cycleStats) {
				buf := p.Get().(*[]byte)
				s.work += uint64(touch(*buf, hold))
				p.Put(buf)
			}
		}},
		{"make", func(*atomic.Uint64) cycle {
			// the baseline: no recycling at all, every cycle allocates and
			// every buffer is dropped
			return func(hold int, s *cycleStats) {
				buf := make([]byte, bufSize)
				s.work += uint64(touch(buf, hold))
				s.misses++
				s.leaks++
			}
		}},
	}

	for _, pool := range pools {
		for _, hold := range holdSizes {
			for _, par := range parallelisms {
				name := fmt.Sprintf("%s/hold%d/par%d", pool.name, hold, par)

				b.Run(name, func(b *testing.B) {
					var misses, leaks atomic.Uint64
					run := pool.make(&misses)

					b.SetParallelism(par)
					b.ReportAllocs()
					b.ResetTimer()

					b.RunParallel(func(pb *testing.PB) {
						var s cycleStats
						for pb.Next() {
							run(hold, &s)
						}
						s.flush(&misses, &leaks)
					})

					b.StopTimer()
					reportCycles(b, misses.Load(), leaks.Load())
				})
			}
		}
	}
}

// TestLeakyBufferExclusive guards the benchmark: cycle timings only mean
// something if the free list actually hands each buffer to one goroutine at a
// time. Every worker stamps its own id into the buffer it took and checks the
// stamp is still there when it gives it back; under -race a double handout
// shows up as a data race as well.
func TestLeakyBufferExclusive(t *testing.T) {
	const (
		workers = 32
		cycles  = 2000
	)

	l := newLeakyBuffer(4, bufSize)
	l.prefill()

	var wg sync.WaitGroup
	for id := 1; id <= workers; id++ {
		wg.Add(1)
		go func(id byte) {
			defer wg.Done()
			for range cycles {
				buf, _ := l.get()
				if len(buf) != bufSize {
					t.Errorf("get returned %d bytes, want %d", len(buf), bufSize)
					return
				}
				buf[0], buf[len(buf)-1] = id, id
				runtime.Gosched()
				if buf[0] != id || buf[len(buf)-1] != id {
					t.Errorf("worker %d: buffer was handed out twice", id)
					return
				}
				l.put(buf)
			}
		}(byte(id))
	}
	wg.Wait()

	if n := len(l.free); n > cap(l.free) {
		t.Errorf("free list holds %d buffers, over its capacity of %d", n, cap(l.free))
	}
}
