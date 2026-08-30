// Package memtable is the write buffer of the LSM tree: an in-memory,
// concurrently writable, ordered set of versioned key/value entries, indexed
// by the skiplist in internal/db/memtable/cslbench.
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
	"hedgedb/go/internal/db/memtable/cslbench"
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

// DefaultMemoryBudget mirrors memtable_config::memory_budget_cap in
// ../HedgeDB/src/db/memtable.h.
const DefaultMemoryBudget = 32 << 20

// defaultP is the skiplist's level probability: with p = 0.5 a node gets one
// more layer half the time, giving the usual log2(n) expected search.
const defaultP = 1 / math.E

// entryOverhead is the value-type tag byte stored between the key and the
// value, the +1 of ../HedgeDB/src/db/memtable.cc:243. It is really written, not
// just charged: buf[len(key):] is then the tagged value span that put_async
// hands to the WAL at ../HedgeDB/src/db/memtable.cc:252.
const entryOverhead = 1

var (
	// ErrOutOfMemory says the C allocator could not give the arena another
	// chunk. It is the only capacity failure: the arena grows on demand, so
	// a full memtable is a number, not an error.
	ErrOutOfMemory = errors.New("arena could not allocate")

	// ErrClosed says the memtable has been closed and its arena freed.
	ErrClosed = errors.New("memtable is closed")

	// ErrDuplicateSeqNr says the internal key (key, seqNr) was already
	// present. seqNrs are the caller's to allocate and must be unique;
	// nothing else detects a reused one.
	ErrDuplicateSeqNr = errors.New("duplicate (key, seqNr)")

	ErrInvalidKind         = errors.New("invalid entry kind")
	ErrInvalidMemoryBudget = errors.New("memory budget must be positive")
	ErrInvalidP            = errors.New("skiplist p must be in (0, 1]")
	ErrInvalidArenaShards  = errors.New("arena shards must not be negative")
)

type Config struct {
	// MemoryBudget is the bytes — key + tag + value, over every version —
	// its owner will let the memtable hold before sealing it. Nothing
	// enforces it: it is what Put's running total is compared against, and
	// it sizes the arena's chunks and flush quantum.
	MemoryBudget int64
	// P is the skiplist's level probability.
	P float32
	// ArenaShards is how many shards the arena is striped into, one per P
	// by default, rounded down to a power of two.
	ArenaShards int
}

func DefaultConfig() Config {
	return Config{MemoryBudget: DefaultMemoryBudget, P: defaultP}
}

type Memtable struct {
	list  *cslbench.MemList
	arena *arena
	cfg   Config
	// count is the one line every Put still shares. Sharding it like the
	// arena's counters would mean Len() had to sum the shards; do that only
	// if a benchmark says the line costs something.
	count  atomic.Int64
	closed atomic.Bool
}

func New(cfg Config) (*Memtable, error) {
	if cfg.MemoryBudget <= 0 {
		return nil, ErrInvalidMemoryBudget
	}
	if cfg.P <= 0 || cfg.P > 1.0 {
		return nil, ErrInvalidP
	}
	if cfg.ArenaShards < 0 {
		return nil, ErrInvalidArenaShards
	}

	return &Memtable{
		list:  cslbench.NewMemList(cfg.P),
		arena: newArena(cfg.MemoryBudget, cfg.ArenaShards),
		cfg:   cfg,
	}, nil
}

// Put stores one version of key and returns how many bytes the memtable holds:
// the seal-and-flush signal, since nothing else limits it.
//
//	used, err := m.Put(k, v, seq, memtable.KindValue)
//	if used >= cfg.MemoryBudget { seal(m) }
//
// The total is batched per shard, so it is a lower bound — it lags by at most
// MemoryBudget/16 and can repeat or dip, making a seal late, never early. Size
// is the exact one. It comes back on the error paths too.
//
// seqNr comes from the caller and must be unique and monotonic; a repeat is
// rejected with ErrDuplicateSeqNr and leaks the arena bytes it had taken, since
// a bump pointer cannot give space back.
//
// A delete is a Put with KindTombstone and an empty value. Both key and value
// are copied into the arena.
func (m *Memtable) Put(key, value []byte, seqNr uint64, kind Kind) (int64, error) {
	if len(key) < keys.MinKeyLen || len(key) > keys.MaxKeyLen {
		return m.arena.used(), keys.ErrInvalidKeyLen
	}
	if !kind.valid() {
		return m.arena.used(), ErrInvalidKind
	}
	if m.closed.Load() {
		return m.arena.used(), ErrClosed
	}

	// One hand-out per entry, laid out [ key | tag | value ]: the skiplist
	// stores both spans by value inside the node.
	buf, used := m.arena.alloc(len(key) + entryOverhead + len(value))
	if buf == nil {
		return used, ErrOutOfMemory
	}

	copy(buf, key)
	buf[len(key)] = uint8(kind)
	copy(buf[len(key)+entryOverhead:], value)

	k := cslbench.MemKey{User: buf[:len(key):len(key)], Seq: seqNr}
	v := cslbench.MemValue{Value: buf[len(key)+entryOverhead:], Tag: uint8(kind)}

	if !m.list.Add(k, v) {
		return used, ErrDuplicateSeqNr
	}

	m.count.Add(1)
	return used, nil
}

// Get returns the newest version of key. A tombstone counts as found — the
// caller stops there rather than looking in older levels — and comes back with
// a nil value and KindTombstone.
//
// The returned value is borrowed from the memtable; clone it to keep it.
func (m *Memtable) Get(key []byte) ([]byte, Kind, bool) {
	it := m.list.SeekGE(cslbench.MemKey{User: key, Seq: math.MaxUint64})
	if !it.Valid() {
		return nil, 0, false
	}

	if !bytes.Equal(it.Key().User, key) {
		return nil, 0, false
	}

	v := it.Value()
	if Kind(v.Tag) == KindTombstone {
		return nil, KindTombstone, true
	}
	return v.Value, Kind(v.Tag), true
}

// Size is the arena bytes handed out: key + tag + value over every version. It
// sums the shards, so unlike Put's batched total it is exact once the writers
// are quiet.
func (m *Memtable) Size() int64 { return m.arena.used() }

// Reserved is the C memory the arena holds: whole chunks, so it runs ahead of
// Size by their unfilled tails.
func (m *Memtable) Reserved() int64 { return m.arena.reserved() }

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
