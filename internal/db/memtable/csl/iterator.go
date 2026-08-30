package csl

// Iterator is a forward cursor over every node of the list, in key order. It
// observes concurrent Adds and is never invalidated: the list never unlinks a
// node a reader can still reach.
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

func (it *Iterator) Seq() uint64 {
	return it.curr.seq
}

// Value borrows the value under the cursor; only valid while Valid() holds.
func (it *Iterator) Value() []byte {
	return it.curr.Value()
}

func (it *Iterator) Tag() byte {
	return it.curr.Tag()
}
