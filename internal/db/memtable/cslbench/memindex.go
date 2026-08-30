package cslbench

import "bytes"

// This file is the memtable's instantiation of the generic skiplist, and it
// lives here only because it has to.
//
// go1.26.4 cannot instantiate this package's generic types from another
// package: node.go's `type nodePtr[K, V] = atomic.Pointer[Node[K, V]]` is a
// generic type alias that refers back to Node, which itself contains a
// nodePtr, and substituting through that cycle deadlocks the compiler's type
// checker (cmd/compile/internal/types2.(*Named).unpack, reached from
// newAliasInstance). Any package that so much as names
// ConcurrentSkiplist[X, Y] hits it. Naming only the concrete types below does
// not, so the instantiation is done here and internal/db/memtable consumes a
// plain, non-generic API.
//
// Changing that one line in node.go to `type nodePtr[K, V] struct {
// atomic.Pointer[Node[K, V]] }` — layout-identical, methods promoted — makes
// the bug go away and this file unnecessary.

// MemKey is the memtable's internal key: user key ascending, seqNr
// descending, so the newest version of a key sorts first and a seek to
// (key, MaxUint64) lands on it. It mirrors memtable_cmp in
// ../HedgeDB/src/db/skiplist.h.
type MemKey struct {
	User []byte
	Seq  uint64
}

func (k MemKey) Less(o MemKey) bool {
	if c := bytes.Compare(k.User, o.User); c != 0 {
		return c < 0
	}
	return k.Seq > o.Seq
}

func (k MemKey) Eq(o MemKey) bool {
	return k.Seq == o.Seq && bytes.Equal(k.User, o.User)
}

// MemValue is what a MemKey maps to: a value and the one-byte tag saying what
// it is. The tag is opaque here; internal/db/memtable gives it meaning.
type MemValue struct {
	Value []byte
	Tag   uint8
}

// MemList is ConcurrentSkiplist[MemKey, MemValue].
type MemList struct {
	list *ConcurrentSkiplist[MemKey, MemValue]
}

// MemListIter is Iterator[MemKey, MemValue].
type MemListIter struct {
	it Iterator[MemKey, MemValue]
}

func NewMemList(p float32) *MemList {
	return &MemList{list: NewConcurrentSkipList[MemKey, MemValue](p)}
}

// Add inserts one entry, reporting false if that exact MemKey was already
// there.
func (m *MemList) Add(k MemKey, v MemValue) bool { return m.list.Add(k, v) }

// SeekGE returns a cursor on the first key that is not less than k.
func (m *MemList) SeekGE(k MemKey) MemListIter { return MemListIter{it: m.list.SeekGE(k)} }

// First returns a cursor on the smallest key.
func (m *MemList) First() MemListIter { return MemListIter{it: m.list.First()} }

func (i *MemListIter) Valid() bool     { return i.it.Valid() }
func (i *MemListIter) Next()           { i.it.Next() }
func (i *MemListIter) Key() MemKey     { return i.it.Key() }
func (i *MemListIter) Value() MemValue { return i.it.Value() }
