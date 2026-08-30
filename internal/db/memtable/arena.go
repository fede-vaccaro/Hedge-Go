package memtable

/*
#include <stdlib.h>

// Wrapped rather than called as C.malloc, which aborts the process on failure;
// here NULL comes back as a nil pointer. Aligned so no two chunks share a cache
// line. Freed with plain free().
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
// otherwise. It clears one maximal entry (a 255-byte key, the tag, a 64 KiB
// value) with room to spare, so a write rarely means a malloc, and is small
// enough that a memtable grows in steps rather than in leaps.
const DefaultChunkSize = 128 << 10

// arena is the memtable's entry storage: C memory in per-shard chunk lists,
// bumped, never freed piecewise, released whole by close().
//
// Off the Go heap because the entry bytes are the bulk of a memtable and none
// of it should be scanned or counted against the heap goal; striped one shard
// per P so writers neither share a bump pointer nor false-share the entries
// they lay down. A shard that runs out links another chunk, so there is no
// capacity and alloc never fails — the memory budget is only a chunk size, and
// deciding when the memtable is full is the owner's business.
//
// Hand-outs are borrowed: they do not keep the arena alive, and close() leaves
// every one of them dangling.
type arena struct {
	shards    []*arenaShard
	mask      int64
	chunkSize int64
	// reserved is the C memory held right now: whole chunks, so it runs
	// ahead of the bytes handed out by their unfilled tails. Written once
	// per chunk, so sharing a line with the fields above costs nothing.
	reserved atomic.Int64
	closed   atomic.Bool
}

type arenaShard struct {
	cur atomic.Pointer[arenaChunk]
	mu  sync.Mutex
	_   [arenaShardPadding]byte
}

// arenaChunk is one C region and the offset into it. The header is Go memory —
// it holds a Go pointer, which C memory may not — and prev links back to the
// chunk this one replaced.
type arenaChunk struct {
	off    atomic.Int64
	region []byte
	prev   *arenaChunk
	_      [arenaChunkPadding]byte
}

const (
	arenaShardPadding = cacheLineSize -
		unsafe.Sizeof(atomic.Pointer[arenaChunk]{}) -
		unsafe.Sizeof(sync.Mutex{})

	arenaChunkPadding = cacheLineSize -
		unsafe.Sizeof(atomic.Int64{}) -
		unsafe.Sizeof([]byte{}) -
		// prev, as a uintptr: naming the type inside its own size
		// constant is a cycle the compiler refuses.
		unsafe.Sizeof(uintptr(0))
)

// Each of these is exactly one cache line, and stops compiling if a field is
// added without fixing the padding.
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

// shardCount rounds down to a power of two so the shard index can be masked.
func shardCount(requested int) int {
	n := 1
	for n*2 <= requested {
		n *= 2
	}
	return n
}

// newArena builds an arena whose shards grow a chunk at a time. Pass 0 for
// either argument to get the default: DefaultChunkSize, and one shard per P.
// A small chunk exercises the growth path. Nothing is allocated until a writer
// lands on a shard.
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
		a.shards[i] = new(arenaShard)
	}
	return a
}

// Alloc carves n bytes off this P's shard, growing it by a chunk when it is
// full: the csl.Allocator the skiplist takes its nodes and values from.
// It never returns nil — a failed malloc panics, and so does an arena that has
// been closed — and the bytes are not zeroed.
func (a *arena) Alloc(n int) []byte {
	var i int64
	if a.mask != 0 {
		i = localArenaIndex() & a.mask
	}
	s := a.shards[i]

	if buf := s.alloc(n); buf != nil {
		return buf
	}
	return a.grow(s, n)
}

func (s *arenaShard) alloc(n int) []byte {
	c := s.cur.Load()
	if c == nil {
		return nil
	}
	return c.alloc(n)
}

// alloc bumps one chunk. The CAS never hands out a range that did not fit, so a
// large entry failing leaves the offset alone and smaller ones still fit after
// it — which an Add-then-refund would not guarantee.
func (c *arenaChunk) alloc(n int) []byte {
	for {
		cur := c.off.Load()
		end := cur + int64(n)
		if end > int64(len(c.region)) {
			return nil
		}
		if c.off.CompareAndSwap(cur, end) {
			// Capped, so appending to a key or value cannot reach
			// the entry that follows it.
			return c.region[cur:end:end]
		}
	}
}

// grow links a fresh chunk onto s. The mutex means a burst of writers at a
// chunk boundary mallocs once rather than once each.
func (a *arena) grow(s *arenaShard, n int) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Someone may have swapped a chunk in while this goroutine waited.
	if buf := s.alloc(n); buf != nil {
		return buf
	}
	// Checked under the mutex close() takes, so a chunk cannot be linked
	// onto a list that has already been freed.
	if a.closed.Load() {
		panic("memtable: alloc on a closed arena")
	}

	size := a.chunkSize
	if int64(n) > size {
		size = (int64(n) + cacheLineSize - 1) &^ (cacheLineSize - 1)
	}

	c := newArenaChunk(size)

	// Bumped before it is published, so the region cannot go to two callers.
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

// close frees every chunk, once. Nothing here is reachable to the collector, so
// an arena that is never closed leaks; everything it handed out dangles after.
func (a *arena) close() {
	if a.closed.Swap(true) {
		return
	}
	for _, s := range a.shards {
		s.mu.Lock()
		c := s.cur.Swap(nil)
		s.mu.Unlock()

		// The headers are Go memory, so prev stays readable after the
		// region under it is gone.
		for ; c != nil; c = c.prev {
			a.reserved.Add(-int64(len(c.region)))
			C.free(unsafe.Pointer(unsafe.SliceData(c.region)))
		}
	}
}

// Go exposes no "which P am I on", so this is the hint internal/db/wal already
// relies on, copied because that package keeps its own unexported: a sync.Pool
// keeps what it is given on the P that returned it, so a goroutine that stays
// put tends to get its shard back.
//
// It is only a hint — the pool is emptied at every GC and two goroutines can
// share an index — which is why a chunk bumps with a CAS rather than an add.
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
	// Released straight away: the release is what leaves the index on this
	// P for the next caller.
	arenaIndexPool.Put(p)
	return idx
}
