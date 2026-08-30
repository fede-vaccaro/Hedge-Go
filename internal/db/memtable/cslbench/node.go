package cslbench

import (
	"sync"
	"sync/atomic"
	"unsafe"
)

type Node[K Ordered[K], V any] struct {
	Key      K
	flags    atomic.Uint32
	numNexts uint32
	lock     sync.Mutex
	Value    V
	next0    nodePtr[K, V]
}

const (
	flagFullyLinked = uint32(1)
	flagMarked      = uint32(1 << 1)
)

type nodePtr[K Ordered[K], V any] = atomic.Pointer[Node[K, V]]

type (
	node2[K Ordered[K], V any] struct {
		Node[K, V]
		ext [1]nodePtr[K, V]
	}
	node4[K Ordered[K], V any] struct {
		Node[K, V]
		ext [3]nodePtr[K, V]
	}
	node8[K Ordered[K], V any] struct {
		Node[K, V]
		ext [7]nodePtr[K, V]
	}
	node16[K Ordered[K], V any] struct {
		Node[K, V]
		ext [15]nodePtr[K, V]
	}
	node32[K Ordered[K], V any] struct {
		Node[K, V]
		ext [numLevels - 1]nodePtr[K, V]
	}
)

func NewNode[K Ordered[K], V any](k K, level int) *Node[K, V] {
	numNexts := level + 1

	var n *Node[K, V]
	switch {
	case numNexts <= 1:
		n = &Node[K, V]{}
	case numNexts <= 2:
		n = &(&node2[K, V]{}).Node
	case numNexts <= 4:
		n = &(&node4[K, V]{}).Node
	case numNexts <= 8:
		n = &(&node8[K, V]{}).Node
	case numNexts <= 16:
		n = &(&node16[K, V]{}).Node
	default:
		n = &(&node32[K, V]{}).Node
	}

	n.Key = k
	n.numNexts = uint32(numNexts)

	return n
}

func (n *Node[K, V]) getNexts() []nodePtr[K, V] {
	return unsafe.Slice(&n.next0, n.numNexts)
}

func (n *Node[K, V]) nextPtrAt(layer int32) *nodePtr[K, V] {
	off := uintptr(layer) * unsafe.Sizeof(n.next0)
	return (*nodePtr[K, V])(unsafe.Add(unsafe.Pointer(&n.next0), off))
}

func (n *Node[K, V]) nextAt(layer int32) *Node[K, V] {
	return n.nextPtrAt(layer).Load()
}

func (n *Node[K, V]) okToDelete(levelFound int32) bool {
	flags := n.flags.Load()

	marked := flags&flagMarked > 0
	fullyLinked := flags&flagFullyLinked > 0

	return fullyLinked && (int32(n.numNexts)-1 == levelFound) && !marked
}

func (n *Node[K, V]) setFullyLinked() {
	n.flags.Or(flagFullyLinked)
}

func (n *Node[K, V]) setMarked() {
	n.flags.Or(flagMarked)
}

func (n *Node[K, V]) marked() bool {
	return n.flags.Load()&flagMarked > 0
}

func (n *Node[K, V]) fullyLinked() bool {
	return n.flags.Load()&flagFullyLinked > 0
}

func (n *Node[K, V]) getFlags() uint32 {
	return n.flags.Load()
}
