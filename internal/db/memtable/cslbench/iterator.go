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
type Iterator[K Ordered[K], V any] struct {
	s    *ConcurrentSkiplist[K, V]
	curr *Node[K, V]
}

// First returns a cursor on the smallest key in the list.
func (s *ConcurrentSkiplist[K, V]) First() Iterator[K, V] {
	return Iterator[K, V]{s: s, curr: s.head.nextAt(0)}
}

// SeekGE returns a cursor on the first key that is not less than k, or an
// invalid cursor if there is none.
//
// The descent mirrors findNode's, minus the preds/succs bookkeeping: the node
// it lands on is the one findNode would leave in succs[0].
func (s *ConcurrentSkiplist[K, V]) SeekGE(k K) Iterator[K, V] {
	var (
		pred = s.head
		curr *Node[K, V]
	)

	for layer := maxLevel; layer >= 0; layer-- {
		curr = pred.nextAt(layer)
		for curr == s.head || (curr.Key.Less(k) && curr != s.tail) {
			pred = curr
			curr = pred.nextAt(layer)
		}
	}

	return Iterator[K, V]{s: s, curr: curr}
}

// Valid reports whether the cursor is on a node; once it goes false it stays
// false.
func (it *Iterator[K, V]) Valid() bool {
	return it.curr != nil && it.curr != it.s.tail
}

// Next advances to the following key. Calling it on an invalid cursor is a
// no-op.
func (it *Iterator[K, V]) Next() {
	if !it.Valid() {
		return
	}
	it.curr = it.curr.nextAt(0)
}

// Key returns the key under the cursor; only valid while Valid() holds.
func (it *Iterator[K, V]) Key() K {
	return it.curr.Key
}

// Value returns the value under the cursor; only valid while Valid() holds.
func (it *Iterator[K, V]) Value() V {
	return it.curr.Value
}
