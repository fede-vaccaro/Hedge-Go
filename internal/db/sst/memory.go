package sst

/*
#include <stdlib.h>

static void *sst_alloc(size_t n) {
	return malloc(n);
}
*/
import "C"

import (
	"errors"
	"math"
	"sync/atomic"
	"unsafe"

	"hedgedb/go/internal/db/qf"
)

// MemoryUsage counts live off-heap SST storage. Share one zero-initialized
// instance across a database's builds and opens. Do not copy it after use.
type MemoryUsage struct {
	index  atomic.Int64
	filter atomic.Int64
}

// IndexBytes returns the bytes held by encoded indexes and their meta-indexes.
func (m *MemoryUsage) IndexBytes() int64 { return m.index.Load() }

// FilterBytes returns the bytes held by resident quotient filters.
func (m *MemoryUsage) FilterBytes() int64 { return m.filter.Load() }

// DefaultMemory tracks tables built or opened with a nil Config.Memory.
var DefaultMemory MemoryUsage

type allocator func(int) []byte

func allocBytes(n int) []byte {
	p := C.sst_alloc(C.size_t(n))
	if p == nil {
		return nil
	}
	return unsafe.Slice((*byte)(p), n)
}

func (s *SST) allocIndex(f footer, alloc allocator) error {
	const entrySize = int(unsafe.Sizeof(metaIndexEntry{}))
	n, size, keys := f.indexBlocks, f.cfg.BlockSize, f.metaIndexKeyBytes
	if n <= 0 || size <= 0 || keys < n || size > math.MaxInt-entrySize ||
		n > (math.MaxInt-keys)/(size+entrySize) {
		return errors.New("invalid SST resident index size")
	}
	buf := alloc(n*(size+entrySize) + keys)
	if buf == nil {
		return errors.New("SST index allocation failed")
	}
	s.indexBytes = buf
	s.memory.index.Add(int64(len(buf)))
	end := n * (size + entrySize)
	s.index.meta = unsafe.Slice((*metaIndexEntry)(unsafe.Pointer(unsafe.SliceData(buf))), n)
	s.index.blocks = buf[n*entrySize : end : end]
	s.index.keys = buf[end:]
	return nil
}

func (s *SST) allocFilter(size int, alloc allocator) error {
	s.filterBytes = alloc(size)
	if s.filterBytes == nil {
		return errors.New("SST filter allocation failed")
	}
	s.memory.filter.Add(int64(size))
	return nil
}

func (s *SST) freeStorage() {
	if s.indexBytes != nil {
		s.index = residentIndex{}
		C.free(unsafe.Pointer(unsafe.SliceData(s.indexBytes)))
		s.memory.index.Add(-int64(len(s.indexBytes)))
		s.indexBytes = nil
	}
	if s.filterBytes != nil {
		s.filter = qf.Filter{}
		C.free(unsafe.Pointer(unsafe.SliceData(s.filterBytes)))
		s.memory.filter.Add(-int64(len(s.filterBytes)))
		s.filterBytes = nil
	}
}
