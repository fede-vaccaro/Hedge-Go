// Package memtable is the write buffer of the LSM tree: an in-memory,
// concurrently writable, ordered set of versioned key/value entries, indexed
// by the skiplist in internal/db/memtable/csl.
//
// Entries are versioned and never overwritten in place: the index is keyed by
// (user key ascending, seqNr descending), so every Put of a key is its own
// entry and the newest version sorts first. A delete is a KindTombstone entry.
//
// Everything the read path returns is borrowed from the arena, which is C
// memory: Close frees it, and every key and value handed out dangles from that
// moment. Clone what has to outlive the memtable, and do close it — the
// collector cannot.
package memtable

import (
	"bytes"
	"errors"
	"math"
	"sync/atomic"

	"hedgedb/go/internal/db/keys"
	"hedgedb/go/internal/db/memtable/csl"
	"hedgedb/go/internal/db/record"
)

// Kind tags what a stored entry means. 0 is left free for the value-pointer
// kind that arrives with the value log.
type Kind = record.Kind

const (
	KindValue     = record.KindValue
	KindTombstone = record.KindTombstone
)

const defaultP = 1 / math.E

const entryOverhead = 1

var (
	ErrClosed         = errors.New("memtable is closed")
	ErrDuplicateSeqNr = errors.New("duplicate (key, seqNr)")

	ErrInvalidKind        = record.ErrInvalidKind
	ErrInvalidChunkSize   = errors.New("chunk size must not be negative")
	ErrInvalidP           = errors.New("skiplist p must be in (0, 1]")
	ErrInvalidArenaShards = errors.New("arena shards must not be negative")
)

// Config holds the memtable's knobs; a zero field takes the default. There is
// no memory budget here: the arena grows as it fills and never fails, so
// deciding a memtable is full, by watching Size, is the owner's business.
type Config struct {
	ChunkSize   int64
	P           float32
	ArenaShards int
}

func DefaultConfig() Config {
	return Config{ChunkSize: DefaultChunkSize, P: defaultP}
}

type Memtable struct {
	list   *csl.ConcurrentSkiplist
	arena  *arena
	cfg    Config
	count  atomic.Int64
	closed atomic.Bool
}

func New(cfg Config) (*Memtable, error) {
	if cfg.ChunkSize < 0 {
		return nil, ErrInvalidChunkSize
	}
	if cfg.P <= 0 || cfg.P > 1.0 {
		return nil, ErrInvalidP
	}
	if cfg.ArenaShards < 0 {
		return nil, ErrInvalidArenaShards
	}

	a := newArena(cfg.ChunkSize, cfg.ArenaShards)

	return &Memtable{
		list:  csl.NewConcurrentSkipList(cfg.P, a),
		arena: a,
		cfg:   cfg,
	}, nil
}

// Put stores one version of key, copying both key and value into the arena. The
// memtable has no capacity, so a Put fails only on a bad argument, a closed
// memtable, or a seqNr already used for that key — seqNr comes from the caller
// and must be unique and monotonic.
//
// A delete is a Put with KindTombstone and an empty value.
func (m *Memtable) Put(key, value []byte, seqNr uint64, kind Kind) error {
	if len(key) < keys.MinKeyLen || len(key) > keys.MaxKeyLen {
		return keys.ErrInvalidKeyLen
	}
	if !kind.Valid() {
		return ErrInvalidKind
	}
	if m.closed.Load() {
		return ErrClosed
	}

	return m.insert(m.arena, key, value, seqNr, kind)
}

func (m *Memtable) insert(alloc csl.Allocator, key, value []byte, seqNr uint64, kind Kind) error {
	if !m.list.AddWithAllocator(alloc, key, seqNr, uint8(kind), value) {
		return ErrDuplicateSeqNr
	}

	m.count.Add(1)
	return nil
}

// Get returns the newest version of key, borrowed from the memtable. A
// tombstone counts as found, with a nil value and KindTombstone.
func (m *Memtable) Get(key []byte) ([]byte, Kind, bool) {
	it := m.list.SeekGE(key, math.MaxUint64)
	if !it.Valid() || !bytes.Equal(it.Key(), key) {
		return nil, 0, false
	}

	kind := Kind(it.Tag())
	if kind == KindTombstone {
		return nil, KindTombstone, true
	}
	return it.Value(), kind, true
}

// Size is the C memory the arena holds. It moves a whole chunk at a time, so it
// runs ahead of the entries by the chunks' unfilled tails.
func (m *Memtable) Size() int64 { return m.arena.reserved.Load() }

// Close frees the arena, once. Everything the memtable handed out points into
// freed memory afterwards; clone first. Nothing else gives the memory back.
func (m *Memtable) Close() {
	if m.closed.Swap(true) {
		return
	}
	m.arena.close()
}

// Len is the number of entries, counting every version of a key separately.
func (m *Memtable) Len() int64 { return m.count.Load() }
