package wal

import (
	"sync"
	"sync/atomic"
)

const unassignedIndex = -1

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
