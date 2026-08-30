package memtable

import (
	"math"
	"sync/atomic"

	"hedgedb/go/internal/db/wal"
)

type sequence struct {
	last atomic.Uint64
}

func (s *sequence) reserve(n uint64) (uint64, error) {
	for {
		last := s.last.Load()
		if n >= math.MaxUint64-last {
			return 0, wal.ErrSeqNrOverflow
		}
		if s.last.CompareAndSwap(last, last+n) {
			return last + 1, nil
		}
	}
}
