// Package memtable is the write buffer of the LSM tree: an in-memory,
// concurrently writable, ordered set of versioned key/value entries, indexed
// by the skiplist in internal/db/memtable/csl.
//
// Entries are versioned and never overwritten in place. The index is keyed by
// (user key ascending, seqNr descending), matching memtable_cmp in
// ../HedgeDB/src/db/skiplist.h, so every Put of a key is its own entry and the
// newest version sorts first; Get is therefore a seek to (key, MaxUint64). A
// delete is a KindTombstone entry — there is no Remove, and the skiplist's own
// Remove goes unused.
//
// Everything the read path returns is borrowed from the arena, which is C
// memory (see arena.go): Close frees it, and every key and value handed out
// dangles from that moment. Clone what has to outlive the memtable, close only
// once nothing is reading, and do close — the collector cannot.
package memtable

import (
	"bytes"
	"errors"
	"math"
	"sync/atomic"

	"hedgedb/go/internal/db/keys"
	"hedgedb/go/internal/db/memtable/csl"
)

// Kind tags what a stored entry means. The numbering follows value_type in
// ../HedgeDB/include/types.h; 0 is left free for the value-pointer kind that
// arrives with the value log.
type Kind uint8

const (
	KindValue     Kind = 1 // an in-place value
	KindTombstone Kind = 2 // the key was deleted at this seqNr
)

func (k Kind) valid() bool { return k == KindValue || k == KindTombstone }

func (k Kind) String() string {
	switch k {
	case KindValue:
		return "value"
	case KindTombstone:
		return "tombstone"
	default:
		return "invalid"
	}
}

// defaultP is the skiplist's level probability: with p = 0.5 a node gets one
// more layer half the time, giving the usual log2(n) expected search.
const defaultP = 1 / math.E

// entryOverhead is the value-type tag byte the list writes in front of every
// value, the +1 of ../HedgeDB/src/db/memtable.cc:243. It is really written, not
// just charged: the tagged span is what put_async hands to the WAL at
// ../HedgeDB/src/db/memtable.cc:252.
const entryOverhead = 1

var (
	// ErrClosed says the memtable has been closed and its arena freed.
	ErrClosed = errors.New("memtable is closed")

	// ErrDuplicateSeqNr says the internal key (key, seqNr) was already
	// present. seqNrs are the caller's to allocate and must be unique;
	// nothing else detects a reused one.
	ErrDuplicateSeqNr = errors.New("duplicate (key, seqNr)")

	ErrInvalidKind        = errors.New("invalid entry kind")
	ErrInvalidChunkSize   = errors.New("chunk size must not be negative")
	ErrInvalidP           = errors.New("skiplist p must be in (0, 1]")
	ErrInvalidArenaShards = errors.New("arena shards must not be negative")
)

type Config struct {
	// ChunkSize is how much C memory a shard takes at a time, and so the
	// step Size grows in. Zero means DefaultChunkSize. There is no budget
	// here: the arena grows as it fills and never fails, so deciding a
	// memtable is full — by watching Size — is the owner's business.
	ChunkSize int64
	// P is the skiplist's level probability.
	P float32
	// ArenaShards is how many shards the arena is striped into, one per P
	// by default, rounded down to a power of two.
	ArenaShards int
}

func DefaultConfig() Config {
	return Config{ChunkSize: DefaultChunkSize, P: defaultP}
}

type Memtable struct {
	list  *csl.ConcurrentSkiplist
	arena *arena
	cfg   Config
	// count is the one line every Put shares. Sharding it would mean Len()
	// had to sum the shards; do that only if a benchmark says the line
	// costs something.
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

// Put stores one version of key. The memtable has no capacity — the arena
// grows as it fills — so a Put fails only on a bad argument, a reused seqNr or
// a closed memtable. Size is what it holds; deciding it is full and sealing it
// belongs to the owner.
//
// seqNr comes from the caller and must be unique and monotonic; a repeat is
// rejected with ErrDuplicateSeqNr, which the list finds before it allocates, so
// a rejected Put costs the arena nothing.
//
// A delete is a Put with KindTombstone and an empty value. Both key and value
// are copied into the arena.
func (m *Memtable) Put(key, value []byte, seqNr uint64, kind Kind) error {
	if len(key) < keys.MinKeyLen || len(key) > keys.MaxKeyLen {
		return keys.ErrInvalidKeyLen
	}
	if !kind.valid() {
		return ErrInvalidKind
	}
	if m.closed.Load() {
		return ErrClosed
	}

	// The list allocates as it inserts: the node, with the key inlined,
	// and the value behind its tag byte in a hand-out of its own. Both are
	// copied, so the caller keeps its buffers.
	if !m.list.Add(key, seqNr, uint8(kind), value) {
		return ErrDuplicateSeqNr
	}

	m.count.Add(1)
	return nil
}

// Get returns the newest version of key. A tombstone counts as found — the
// caller stops there rather than looking in older levels — and comes back with
// a nil value and KindTombstone.
//
// The returned value is borrowed from the memtable; clone it to keep it.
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

// Close frees the arena, once. Everything the memtable handed out — Get's
// values, Iterator's KeyRef and ValueRef — points into freed memory
// afterwards; clone first. Nothing else gives the memory back.
func (m *Memtable) Close() {
	if m.closed.Swap(true) {
		return
	}
	m.arena.close()
}

// Len is the number of entries, counting every version of a key separately.
func (m *Memtable) Len() int64 { return m.count.Load() }
