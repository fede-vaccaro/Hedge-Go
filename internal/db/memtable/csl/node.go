package csl

import (
	"bytes"
	"sync"
	"sync/atomic"
	"unsafe"
)

type node struct {
	flags    atomic.Uint32
	numNexts uint32
	seq      uint64
	valPtr   unsafe.Pointer
	valLen   uint32
	keyLen   uint16
	_        [2]byte
	lock     sync.Mutex
	next0    nodePtr
}

type nodePtr = atomic.Pointer[node]

const (
	flagFullyLinked = uint32(1)
	flagMarked      = uint32(1 << 1)
)

const (
	towerOff = unsafe.Offsetof(node{}.next0)
	ptrSize  = unsafe.Sizeof(nodePtr{})
)

// Compile-time assertions on the node layout.
const (
	_ = uint(towerOff - 40)
	_ = uint(40 - towerOff)
	_ = uint(ptrSize - 8)
	_ = uint(8 - ptrSize)
)

func align8(n uintptr) uintptr { return (n + 7) &^ 7 }

// EntrySize is the most one Add can take from the allocator: a node carrying a
// full tower and its key, plus the tagged value.
func EntrySize(keyLen, valueLen int) int {
	node := align8(towerOff + uintptr(numLevels)*ptrSize + uintptr(keyLen))
	return int(node + align8(uintptr(valueLen)+1))
}

func newNode(alloc Allocator, key []byte, seq uint64, tag byte, value []byte, level int) *node {
	numNexts := uintptr(level) + 1

	buf := alloc.Alloc(int(align8(towerOff + numNexts*ptrSize + uintptr(len(key)))))
	if buf == nil {
		panic("csl: the allocator handed out nothing; is it closed?")
	}

	clear(buf[:towerOff+numNexts*ptrSize])

	n := (*node)(unsafe.Pointer(unsafe.SliceData(buf)))
	n.numNexts = uint32(numNexts)
	n.keyLen = uint16(len(key))
	n.seq = seq
	copy(n.Key(), key)

	vbuf := alloc.Alloc(int(align8(uintptr(len(value)) + 1)))
	if vbuf == nil {
		panic("csl: the allocator handed out nothing; is it closed?")
	}
	vbuf[0] = tag
	copy(vbuf[1:], value)
	n.valPtr = unsafe.Pointer(unsafe.SliceData(vbuf))
	n.valLen = uint32(len(value))

	return n
}

func (n *node) Key() []byte {
	key := unsafe.Add(unsafe.Pointer(n), towerOff+uintptr(n.numNexts)*ptrSize)
	return unsafe.Slice((*byte)(key), n.keyLen)
}

func (n *node) Value() []byte {
	return unsafe.Slice((*byte)(unsafe.Add(n.valPtr, 1)), n.valLen)
}

func (n *node) Tag() byte {
	return *(*byte)(n.valPtr)
}

func (n *node) less(key []byte, seq uint64) bool {
	if c := bytes.Compare(n.Key(), key); c != 0 {
		return c < 0
	}
	return n.seq > seq
}

func (n *node) eq(key []byte, seq uint64) bool {
	return n.seq == seq && bytes.Equal(n.Key(), key)
}

func (n *node) getNexts() []nodePtr {
	return unsafe.Slice(&n.next0, n.numNexts)
}

func (n *node) nextPtrAt(layer int32) *nodePtr {
	return (*nodePtr)(unsafe.Add(unsafe.Pointer(&n.next0), uintptr(layer)*ptrSize))
}

func (n *node) nextAt(layer int32) *node {
	return n.nextPtrAt(layer).Load()
}

func (n *node) okToDelete(levelFound int32) bool {
	flags := n.flags.Load()

	marked := flags&flagMarked > 0
	fullyLinked := flags&flagFullyLinked > 0

	return fullyLinked && (int32(n.numNexts)-1 == levelFound) && !marked
}

func (n *node) setFullyLinked() {
	n.flags.Or(flagFullyLinked)
}

func (n *node) setMarked() {
	n.flags.Or(flagMarked)
}

func (n *node) marked() bool {
	return n.flags.Load()&flagMarked > 0
}

func (n *node) fullyLinked() bool {
	return n.flags.Load()&flagFullyLinked > 0
}

func (n *node) getFlags() uint32 {
	return n.flags.Load()
}
