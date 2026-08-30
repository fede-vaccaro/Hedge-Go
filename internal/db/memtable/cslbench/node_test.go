package cslbench

import (
	"bytes"
	"testing"
	"unsafe"
)

func TestNodeLayout(t *testing.T) {
	if got := unsafe.Offsetof(node{}.next0); got != 40 {
		t.Errorf("the tower starts at %d, want 40", got)
	}
	if got := unsafe.Sizeof(node{}); got != 48 {
		t.Errorf("a one-level node is %d bytes, want 48", got)
	}
}

func TestNodeRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name  string
		key   []byte
		value []byte
		level int
	}{
		{"level0", []byte("k"), []byte("v"), 0},
		{"level1", []byte("some-key"), bytes.Repeat([]byte{7}, 100), 1},
		{"level7", []byte("another-key"), []byte("value"), 7},
		{"topLevel", []byte("top"), []byte("value"), int(maxLevel)},
		{"emptyValue", []byte("tombstone"), nil, 3},
		{"maxKey", bytes.Repeat([]byte{0xAB}, 263), []byte("v"), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newNode(&testAllocator{}, tc.key, 42, 9, tc.value, tc.level)

			if got := int(n.numNexts); got != tc.level+1 {
				t.Errorf("numNexts = %d, want %d", got, tc.level+1)
			}
			if got := n.seq; got != 42 {
				t.Errorf("seq = %d, want 42", got)
			}
			if got := n.Key(); !bytes.Equal(got, tc.key) {
				t.Errorf("Key() = %x, want %x", got, tc.key)
			}
			if got := n.Value(); !bytes.Equal(got, tc.value) {
				t.Errorf("Value() = %x, want %x", got, tc.value)
			}
			if got := n.Tag(); got != 9 {
				t.Errorf("Tag() = %d, want 9", got)
			}
			for layer := range int32(n.numNexts) {
				if got := n.nextAt(layer); got != nil {
					t.Errorf("next at layer %d = %p, want nil", layer, got)
				}
			}

			// The node copies, so the caller's buffers are its own.
			key := bytes.Clone(tc.key)
			for i := range tc.key {
				tc.key[i] = 0
			}
			if !bytes.Equal(n.Key(), key) {
				t.Error("the key was aliased, not copied")
			}
		})
	}
}

// TestNodeAlignment: the arena hands out contiguous, unaligned regions, so
// nothing but newNode's own rounding keeps a node 8-aligned — which it has to
// be for its atomics.
func TestNodeAlignment(t *testing.T) {
	a := &testAllocator{}

	for i := range 4000 {
		key := bytes.Repeat([]byte{byte(i)}, i%263+1)
		value := bytes.Repeat([]byte{byte(i)}, i%97)

		n := newNode(a, key, uint64(i), byte(i), value, i%int(numLevels))

		if off := uintptr(unsafe.Pointer(n)) & 7; off != 0 {
			t.Fatalf("node %d sits at a %d-byte misalignment", i, off)
		}
		if !bytes.Equal(n.Key(), key) {
			t.Fatalf("node %d: key came back as %x", i, n.Key())
		}
		if !bytes.Equal(n.Value(), value) {
			t.Fatalf("node %d: value came back as %x", i, n.Value())
		}
		if n.Tag() != byte(i) {
			t.Fatalf("node %d: tag came back as %d", i, n.Tag())
		}
	}
}
