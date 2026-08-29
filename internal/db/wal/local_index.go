package wal

import (
	"sync"
	"sync/atomic"
)

const unassignedIndex = -1

// A sync.Pool keeps what it is given on the P that returned it, so a goroutine
// that stays on one OS thread tends to get its index, and therefore its WAL
// file, back. It is only a hint: the pool is emptied at every GC and two
// goroutines can share an index, which is why a walFile still takes its lock
var (
	indexPool = sync.Pool{
		New: func() any {
			idx := new(int64)
			*idx = unassignedIndex
			return idx
		},
	}
	indexCounter atomic.Int64
)

// The release is what gives the next caller on this thread the same index
func acquireLocalIndex() *int64 {
	idx := indexPool.Get().(*int64)
	if *idx == unassignedIndex {
		*idx = indexCounter.Add(1) - 1
	}
	return idx
}

func releaseLocalIndex(idx *int64) {
	indexPool.Put(idx)
}
