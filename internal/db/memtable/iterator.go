package memtable

import (
	"math"

	"hedgedb/go/internal/db/memtable/csl"
)

// Iterator is a forward cursor over every entry in the memtable, in internal
// key order: user keys ascending, and within one user key its versions newest
// first. It is the sorted pass a flush drives.
//
// KeyRef and ValueRef borrow memtable-owned memory; clone what has to outlive
// the memtable. A cursor sees concurrent Puts, so take it after the memtable
// has been sealed if a stable snapshot is what you want.
type Iterator struct {
	it csl.Iterator
}

// Iterator returns a cursor already positioned on the first entry.
func (m *Memtable) Iterator() Iterator {
	return Iterator{it: m.list.First()}
}

// Seek positions the cursor on the first entry at or after (key, seqNr).
func (m *Memtable) Seek(key []byte, seqNr uint64) Iterator {
	return Iterator{it: m.list.SeekGE(key, seqNr)}
}

// SeekToKey is Seek at the newest version of key.
func (m *Memtable) SeekToKey(key []byte) Iterator {
	return m.Seek(key, math.MaxUint64)
}

func (i *Iterator) Valid() bool { return i.it.Valid() }

// Next advances the cursor and reports whether it still sits on an entry.
// Calling it on an exhausted cursor is a no-op.
func (i *Iterator) Next() bool {
	i.it.Next()
	return i.it.Valid()
}

// KeyRef is the user key under the cursor, borrowed from the memtable.
func (i *Iterator) KeyRef() []byte { return i.it.Key() }

func (i *Iterator) SeqNr() uint64 { return i.it.Seq() }

func (i *Iterator) Kind() Kind { return Kind(i.it.Tag()) }

// ValueRef is the value under the cursor, borrowed from the memtable. It is
// empty for a tombstone.
func (i *Iterator) ValueRef() []byte { return i.it.Value() }
