package csl

import (
	"bytes"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
)

type ByteKey []byte

func (b ByteKey) Less(o ByteKey) bool { return bytes.Compare(b, o) < 0 }
func (b ByteKey) Eq(o ByteKey) bool   { return bytes.Equal(b, o) }

func checkContiguous[K Ordered[K], V any](
	t *testing.T, name string, n *Node[K, V], ext []nodePtr[K, V], capacity int) {
	t.Helper()

	ptrSize := unsafe.Sizeof(n.next0)
	gap := uintptr(unsafe.Pointer(&ext[0])) - uintptr(unsafe.Pointer(&n.next0))
	if !assert.Equal(t, ptrSize, gap, "%s: ext must directly follow next0", name) {
		return
	}

	n.numNexts = uint32(capacity)
	nexts := n.getNexts()

	if !assert.Len(t, nexts, capacity, "%s: nexts length", name) {
		return
	}
	assert.Equal(t, unsafe.Pointer(&n.next0), unsafe.Pointer(&nexts[0]),
		"%s: nexts[0] must alias next0", name)
	for i := range ext {
		assert.Equal(t, unsafe.Pointer(&ext[i]), unsafe.Pointer(&nexts[i+1]),
			"%s: nexts[%d] must alias ext[%d]", name, i+1, i)
	}
}

func checkLayout[K Ordered[K], V any](t *testing.T, name string) {
	t.Helper()

	n2 := &node2[K, V]{}
	checkContiguous(t, name+"/node2", &n2.Node, n2.ext[:], 2)
	n4 := &node4[K, V]{}
	checkContiguous(t, name+"/node4", &n4.Node, n4.ext[:], 4)
	n8 := &node8[K, V]{}
	checkContiguous(t, name+"/node8", &n8.Node, n8.ext[:], 8)
	n16 := &node16[K, V]{}
	checkContiguous(t, name+"/node16", &n16.Node, n16.ext[:], 16)
	n32 := &node32[K, V]{}
	checkContiguous(t, name+"/node32", &n32.Node, n32.ext[:], int(numLevels))
}

func TestNodeLayout(t *testing.T) {
	checkLayout[KeyType, struct{}](t, "KeyType/struct{}")
	checkLayout[ByteKey, string](t, "ByteKey/string")
}

func TestNodeNoHeaderOverrun(t *testing.T) {
	sentinel := &Node[KeyType, struct{}]{}

	for level := 0; level <= int(maxLevel); level++ {
		n := NewNode[KeyType, struct{}](12345, level)
		n.setFullyLinked()

		nexts := n.getNexts()
		if !assert.Len(t, nexts, level+1, "level %d", level) {
			return
		}
		for i := range nexts {
			nexts[i].Store(sentinel)
		}

		assert.Equal(t, KeyType(12345), n.Key, "level %d: Key clobbered", level)
		assert.Equal(t, uint32(level+1), n.numNexts, "level %d: numNexts clobbered", level)
		assert.True(t, n.fullyLinked(), "level %d: flags clobbered", level)
		assert.False(t, n.marked(), "level %d: flags clobbered", level)

		for i := range nexts {
			assert.Same(t, sentinel, nexts[i].Load(), "level %d: slot %d", level, i)
		}
	}
}

func requireFinalizersRun(t *testing.T) {
	t.Helper()

	fired := make(chan struct{})
	func() {
		orphan := NewNode[KeyType, struct{}](999, 0)
		runtime.SetFinalizer(orphan, func(*Node[KeyType, struct{}]) { close(fired) })
	}()

	deadline := time.After(10 * time.Second)
	for {
		runtime.GC()
		select {
		case <-fired:
			return
		case <-deadline:
			t.Fatal("negative control: finalizers never ran, so this test cannot detect a tracing bug")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestNextsAreGCTraced(t *testing.T) {
	const numChildren = int(maxLevel) + 1

	requireFinalizersRun(t)

	var finalized atomic.Int32
	parent := NewNode[KeyType, struct{}](0, int(maxLevel))
	nexts := parent.getNexts()

	for i := range nexts {
		child := NewNode[KeyType, struct{}](KeyType(i+1), 0)
		runtime.SetFinalizer(child, func(*Node[KeyType, struct{}]) {
			finalized.Add(1)
		})
		nexts[i].Store(child)
	}

	for range 3 {
		runtime.GC()
		for range 1000 {
			_ = make([]byte, 256)
		}
		runtime.GC()
		time.Sleep(time.Millisecond)
	}

	assert.Zero(t, finalized.Load(), "children reachable only via nexts were collected")

	for i := range nexts {
		child := nexts[i].Load()
		if !assert.NotNil(t, child, "slot %d", i) {
			continue
		}
		assert.Equal(t, KeyType(i+1), child.Key, "slot %d corrupted", i)
	}

	assert.Equal(t, numChildren, len(nexts))
	runtime.KeepAlive(parent)
}
