package memtable

/*
#include <stdlib.h>

static void *arena_chunk_alloc(size_t n) {
	void *p = NULL;
	if (posix_memalign(&p, 64, n) != 0) {
		return NULL;
	}
	return p;
}
*/
import "C"

import (
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

const cacheLineSize = 64

// DefaultChunkSize is what a shard takes at a time unless Config says
// otherwise; it clears one maximal entry with room to spare.
const DefaultChunkSize = 128 << 10

type arena struct {
	shards    []*arenaShard
	mask      int64
	chunkSize int64
	reserved  atomic.Int64
	closed    atomic.Bool
}

type arenaShard struct {
	arena *arena
	cur   atomic.Pointer[arenaChunk]
	mu    sync.Mutex
	_     [arenaShardPadding]byte
}

type arenaChunk struct {
	off    atomic.Int64
	region []byte
	prev   *arenaChunk
	_      [arenaChunkPadding]byte
}

const (
	arenaShardPadding = cacheLineSize - unsafe.Sizeof(uintptr(0)) -
		unsafe.Sizeof(atomic.Pointer[arenaChunk]{}) -
		unsafe.Sizeof(sync.Mutex{})

	arenaChunkPadding = cacheLineSize -
		unsafe.Sizeof(atomic.Int64{}) -
		unsafe.Sizeof([]byte{}) -
		unsafe.Sizeof(uintptr(0))
)

// Compile-time assertions: a shard and a chunk header are one cache line each.
const (
	_ = uint(cacheLineSize - unsafe.Sizeof(arenaShard{}))
	_ = uint(unsafe.Sizeof(arenaShard{}) - cacheLineSize)
	_ = uint(cacheLineSize - unsafe.Sizeof(arenaChunk{}))
	_ = uint(unsafe.Sizeof(arenaChunk{}) - cacheLineSize)
)

func defaultArenaShards() int { return nextPow2(runtime.GOMAXPROCS(0)) }

func nextPow2(n int) int {
	p := 1
	for p < n {
		p *= 2
	}
	return p
}

func shardCount(requested int) int {
	n := 1
	for n*2 <= requested {
		n *= 2
	}
	return n
}

func newArena(chunk int64, shards int) *arena {
	if chunk <= 0 {
		chunk = DefaultChunkSize
	}
	if shards <= 0 {
		shards = defaultArenaShards()
	}
	n := shardCount(shards)

	a := &arena{
		shards:    make([]*arenaShard, n),
		mask:      int64(n - 1),
		chunkSize: chunk,
	}
	for i := range a.shards {
		a.shards[i] = &arenaShard{arena: a}
	}
	return a
}

func (a *arena) Alloc(n int) []byte {
	var i int64
	if a.mask != 0 {
		i = localArenaIndex() & a.mask
	}
	return a.shards[i].Alloc(n)
}

func (s *arenaShard) Alloc(n int) []byte {
	if buf := s.alloc(n); buf != nil {
		return buf
	}
	return s.arena.grow(s, n)
}

func (s *arenaShard) alloc(n int) []byte {
	c := s.cur.Load()
	if c == nil {
		return nil
	}
	return c.alloc(n)
}

func (c *arenaChunk) alloc(n int) []byte {
	for {
		cur := c.off.Load()
		end := cur + int64(n)
		if end > int64(len(c.region)) {
			return nil
		}
		if c.off.CompareAndSwap(cur, end) {
			return c.region[cur:end:end]
		}
	}
}

func (a *arena) grow(s *arenaShard, n int) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()

	if buf := s.alloc(n); buf != nil {
		return buf
	}
	if a.closed.Load() {
		panic("memtable: alloc on a closed arena")
	}

	size := a.chunkSize
	if int64(n) > size {
		size = (int64(n) + cacheLineSize - 1) &^ (cacheLineSize - 1)
	}

	c := newArenaChunk(size)

	buf := c.alloc(n)
	c.prev = s.cur.Load()
	s.cur.Store(c)
	a.reserved.Add(size)

	return buf
}

func newArenaChunk(size int64) *arenaChunk {
	p := C.arena_chunk_alloc(C.size_t(size))
	if p == nil {
		panic("memtable: out of memory")
	}
	return &arenaChunk{region: unsafe.Slice((*byte)(p), size)}
}

func (a *arena) close() {
	if a.closed.Swap(true) {
		return
	}
	for _, s := range a.shards {
		s.mu.Lock()
		c := s.cur.Swap(nil)
		s.mu.Unlock()

		for ; c != nil; c = c.prev {
			a.reserved.Add(-int64(len(c.region)))
			C.free(unsafe.Pointer(unsafe.SliceData(c.region)))
		}
	}
}

const unassignedArenaIndex = -1

var (
	arenaIndexPool = sync.Pool{
		New: func() any {
			idx := new(int64)
			*idx = unassignedArenaIndex
			return idx
		},
	}
	arenaIndexCounter atomic.Int64
)

func localArenaIndex() int64 {
	p := arenaIndexPool.Get().(*int64)
	if *p == unassignedArenaIndex {
		*p = arenaIndexCounter.Add(1) - 1
	}
	idx := *p
	arenaIndexPool.Put(p)
	return idx
}
