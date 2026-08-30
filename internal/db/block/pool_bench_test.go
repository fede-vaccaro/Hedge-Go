package block

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

var bufSize = 4 * 1024

var holdSizes = []int{0, 256, 4 * 1024}

var parallelisms = []int{1, 4, 16}

var capMultipliers = []int{0, 1, 4}

type leakyBuffer struct {
	free chan []byte
	size int
}

func newLeakyBuffer(capacity, size int) *leakyBuffer {
	return &leakyBuffer{free: make(chan []byte, capacity), size: size}
}

func (l *leakyBuffer) get() ([]byte, bool) {
	select {
	case buf := <-l.free:
		return buf, true
	default:
		return make([]byte, l.size), false
	}
}

func (l *leakyBuffer) put(buf []byte) bool {
	select {
	case l.free <- buf:
		return true
	default:
		return false
	}
}

func (l *leakyBuffer) prefill() {
	for l.put(make([]byte, l.size)) {
	}
}

type mutexPool struct {
	mu   sync.Mutex
	free [][]byte
	cap  int
	size int
}

func newMutexPool(capacity, size int) *mutexPool {
	return &mutexPool{free: make([][]byte, 0, capacity), cap: capacity, size: size}
}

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

func BenchmarkBufferPools(b *testing.B) {
	type cycle func(hold int, s *cycleStats)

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
