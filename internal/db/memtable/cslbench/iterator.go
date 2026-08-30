package cslbench

// Iterator is a forward cursor over the bottom layer of the list, which holds
// every node in key order. It is the ordered scan a memtable flush needs;
// findNode only ever exposes single nodes.
//
// A cursor is invalidated by nothing — the list never unlinks a node while a
// reader can still reach it — but it does observe concurrent Adds: a node
// linked at layer 0 shows up even before it is fully linked at its upper
// layers, which is correct, since Add publishes the node only after it is
// fully built.
type Iterator struct {
	s    *ConcurrentSkiplist
	curr *node
}

// First returns a cursor on the smallest key in the list.
func (s *ConcurrentSkiplist) First() Iterator {
	return Iterator{s: s, curr: s.head.nextAt(0)}
}

// SeekGE returns a cursor on the first entry that is not less than (key, seq),
// or an invalid cursor if there is none.
//
// The descent mirrors findNode's, minus the preds/succs bookkeeping: the node
// it lands on is the one findNode would leave in succs[0].
func (s *ConcurrentSkiplist) SeekGE(key []byte, seq uint64) Iterator {
	var (
		pred = s.head
		curr *node
	)

	for layer := maxLevel; layer >= 0; layer-- {
		curr = pred.nextAt(layer)
		for curr == s.head || (curr != s.tail && curr.less(key, seq)) {
			pred = curr
			curr = pred.nextAt(layer)
		}
	}

	return Iterator{s: s, curr: curr}
}

// Valid reports whether the cursor is on a node; once it goes false it stays
// false.
func (it *Iterator) Valid() bool {
	return it.curr != nil && it.curr != it.s.tail
}

// Next advances to the following entry. Calling it on an invalid cursor is a
// no-op.
func (it *Iterator) Next() {
	if !it.Valid() {
		return
	}
	it.curr = it.curr.nextAt(0)
}

// Key borrows the key under the cursor; only valid while Valid() holds.
func (it *Iterator) Key() []byte {
	return it.curr.Key()
}

// Seq is the sequence number of the version under the cursor.
func (it *Iterator) Seq() uint64 {
	return it.curr.seq
}

// Value borrows the value under the cursor; only valid while Valid() holds.
func (it *Iterator) Value() []byte {
	return it.curr.Value()
}

// Tag is the byte stored in front of the value under the cursor.
func (it *Iterator) Tag() byte {
	return it.curr.Tag()
}
