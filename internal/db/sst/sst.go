package sst

import (
	"bytes"
	"errors"
	"io"
	"math"
	"sync/atomic"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/qf"
)

// Config selects the block settings for new SSTs and whether to build or
// load quotient filters. Zero block fields use defaults. MaxKeys must bound
// the number of records in a nonempty filtered build. Open ignores MaxKeys.
// A nil Memory uses DefaultMemory.
type Config struct {
	Block             block.BlockCfg
	UseQuotientFilter bool
	MaxKeys           uint64
	Memory            *MemoryUsage
}

type tableFile interface {
	io.ReaderAt
	io.Closer
	Name() string
}

// SST owns an open immutable table, its resident index and optional filter.
// Never copy an SST. Hold a reference throughout each use, including lookup.
// Transfer ownership by passing the pointer without acquiring or releasing.
type SST struct {
	refs        atomic.Int64
	done        chan struct{}
	file        tableFile
	footer      footer
	index       residentIndex
	filter      qf.Filter
	memory      *MemoryUsage
	indexBytes  []byte
	filterBytes []byte
}

func newSST(memory *MemoryUsage) *SST {
	if memory == nil {
		memory = &DefaultMemory
	}
	return &SST{memory: memory}
}

func (s *SST) init(f footer) (*SST, error) {
	idx, err := openIndex(f.cfg, s.index.blocks, s.index.meta, s.index.keys)
	if err != nil {
		return nil, err
	}
	if idx.dataBlocks != f.dataBlocks {
		return nil, errors.New("SST separator count disagrees with footer")
	}
	last := idx.meta[len(idx.meta)-1]
	if !bytes.Equal(idx.keys[last.keyOffset:], f.largest) {
		return nil, errors.New("SST final separator disagrees with footer")
	}
	var cursor block.IndexCursor
	if id, ok := idx.findBlockID(&cursor, f.smallest); !ok || id != 0 {
		return nil, errors.New("SST smallest key exceeds first separator")
	}
	s.footer, s.index = f, idx
	s.done = make(chan struct{})
	s.refs.Store(1)
	return s, nil
}

// Path returns the file name supplied to Build or Open.
func (s *SST) Path() string { return s.file.Name() }

// Done returns a channel closed after final cleanup. Save it before releasing
// the reference and wait only after releasing it.
func (s *SST) Done() <-chan struct{} { return s.done }

// Acquire takes another reference and returns the same handle. The caller
// must hold a live reference or a lock protecting one throughout the call.
func (s *SST) Acquire() *SST {
	for {
		n := s.refs.Load()
		if n <= 0 || n == math.MaxInt64 {
			panic("sst: invalid reference acquisition")
		}
		if s.refs.CompareAndSwap(n, n+1) {
			return s
		}
	}
}

// Release gives up one reference. The final release frees resident storage,
// returns any descriptor close error and leaves the file on disk.
func (s *SST) Release() error {
	for {
		n := s.refs.Load()
		if n <= 0 {
			panic("sst: reference underflow")
		}
		if s.refs.CompareAndSwap(n, n-1) {
			if n == 1 {
				return s.destroy()
			}
			return nil
		}
	}
}

func (s *SST) destroy() error {
	s.freeStorage()
	err := s.file.Close()
	close(s.done)
	return err
}
