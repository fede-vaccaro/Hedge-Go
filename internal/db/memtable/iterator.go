package memtable

import (
	"math"

	"hedgedb/go/internal/db/memtable/cslbench"
)

// Iterator is a forward cursor over every entry in the memtable, in internal
// key order: user keys ascending, and within one user key its versions newest
// first.
//
// It is the single sorted pass a flush drives — keeping the first occurrence
// of each user key and dropping the older versions, as _write_index does at
// ../HedgeDB/src/db/index_ops.cc:196.
//
// KeyRef and ValueRef borrow memtable-owned memory; clone what has to outlive
// the memtable. A cursor sees concurrent Puts, so take it after the memtable
// has been sealed if a stable snapshot is what you want.
type Iterator struct {
	it cslbench.MemListIter
}

// Iterator returns a cursor already positioned on the first entry, so the
// loop is
//
//	for it := m.Iterator(); it.Valid(); it.Next() {
func (m *Memtable) Iterator() Iterator {
	return Iterator{it: m.list.First()}
}

// Seek positions the cursor on the first entry at or after (key, seqNr).
// Seeking with seqNr = math.MaxUint64 lands on the newest version of key, if
// the key is present at all.
func (m *Memtable) Seek(key []byte, seqNr uint64) Iterator {
	return Iterator{it: m.list.SeekGE(cslbench.MemKey{User: key, Seq: seqNr})}
}

// SeekToKey is Seek at the newest version of key.
func (m *Memtable) SeekToKey(key []byte) Iterator {
	return m.Seek(key, math.MaxUint64)
}

// Valid reports whether the cursor is on an entry.
func (i *Iterator) Valid() bool { return i.it.Valid() }

// Next advances the cursor and reports whether it still sits on an entry.
// Calling it on an exhausted cursor is a no-op.
func (i *Iterator) Next() bool {
	i.it.Next()
	return i.it.Valid()
}

// KeyRef is the user key under the cursor, borrowed from the memtable.
func (i *Iterator) KeyRef() []byte { return i.it.Key().User }

// SeqNr is the sequence number of the version under the cursor.
func (i *Iterator) SeqNr() uint64 { return i.it.Key().Seq }

// Kind says whether the entry under the cursor is a value or a tombstone.
func (i *Iterator) Kind() Kind { return Kind(i.it.Value().Tag) }

// ValueRef is the value under the cursor, borrowed from the memtable. It is
// empty for a tombstone.
func (i *Iterator) ValueRef() []byte { return i.it.Value().Value }
