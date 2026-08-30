package csl

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
)

// randValues returns n random KeyType values.
func randValues(n int) []KeyType {
	values := make([]KeyType, n)
	for i := range values {
		values[i] = KeyType(rand.Int64())
	}
	return values
}

// checkContains verifies that every value is present in the skip list.
func checkContains(t *testing.T, s *ConcurrentSkiplist[KeyType, struct{}], values []KeyType) {
	t.Helper()
	for _, v := range values {
		if _, ok := s.Get(v); !ok {
			t.Errorf("Contains(%d) = false, want true", v)
		}
	}
}

// checkNotContains verifies that none of the values are present in the skip list.
func checkNotContains(t *testing.T, s *ConcurrentSkiplist[KeyType, struct{}], values []KeyType) {
	t.Helper()
	for _, v := range values {
		if _, ok := s.Get(v); ok {
			t.Errorf("Contains(%d) = true, want false", v)
		}
	}
}

// checkEmpty verifies that the skip list has no nodes: at every level, head
// points directly to tail.
func checkEmpty(t *testing.T, s *ConcurrentSkiplist[KeyType, struct{}]) {
	t.Helper()
	headNexts := s.head.getNexts()
	for layer := int32(0); layer <= maxLevel; layer++ {
		if next := headNexts[layer].Load(); next != s.tail {
			t.Errorf("level %d not empty: head.next = %v, want tail", layer, next)
		}
	}
}

// checkLevelsSorted walks the list at each level and verifies it is sorted.
func checkLevelsSorted(t *testing.T, s *ConcurrentSkiplist[KeyType, struct{}]) {
	t.Helper()
	for layer := int32(0); layer <= maxLevel; layer++ {
		curr := s.head
		for next := curr.getNexts()[layer].Load(); next != s.tail; next = next.getNexts()[layer].Load() {
			if curr != s.head && next.Key < curr.Key {
				t.Errorf("level %d not sorted: key %d follows key %d",
					layer, next.Key, curr.Key)
			}
			curr = next
		}
	}
}

func TestNode(t *testing.T) {
	targetNumLevels := 2
	n := NewNode[KeyType, struct{}](100, targetNumLevels)
	n.setFullyLinked()
	n.setMarked()

	// check flags
	flags := n.getFlags()

	fullyLinked := flags&flagFullyLinked > 0
	if !assert.True(t, fullyLinked) {
		return
	}

	marked := flags&flagMarked > 0
	if !assert.True(t, marked) {
		return
	}

	if !assert.Equal(t, targetNumLevels+1, int(n.numNexts)) {
		return
	}

	nexts := n.getNexts()
	if !assert.Equal(t, targetNumLevels+1, len(nexts)) {
		return
	}

	expected := make([]*Node[KeyType, struct{}], numLevels)
	for i := range nexts {
		n := &Node[KeyType, struct{}]{}
		expected[i] = n
		nexts[i].Store(n)
	}

	nexts = n.getNexts()
	for i := range nexts {
		assert.Equal(t, expected[i], nexts[i].Load())
	}
}

func TestNodeFlags(t *testing.T) {
	n1 := NewNode[KeyType, struct{}](100, 20)
	assert.False(t, n1.fullyLinked())
	assert.False(t, n1.marked())
	n1.setFullyLinked()
	assert.True(t, n1.fullyLinked())
	assert.False(t, n1.marked())

	n2 := NewNode[KeyType, struct{}](124, 12)
	n2.setMarked()
	assert.False(t, n2.fullyLinked())
	assert.True(t, n2.marked())
}

func TestAddContainsAndLevelsSorted(t *testing.T) {
	const n = 1000

	// 1. create n random Int64 (KeyType) values.
	fmt.Println("stage 1: creating", n, "random KeyType values")
	values := randValues(n)

	// 2. add these values to a ConcurrentSkipList.
	fmt.Println("stage 2: adding values to the ConcurrentSkipList")
	s := NewConcurrentSkipList[KeyType, struct{}](0.5)
	for _, v := range values {
		s.Add(v, struct{}{})
	}

	// 3. perform a contains on all of these values.
	fmt.Println("stage 3: checking Contains for every value")
	checkContains(t, s, values)

	// 4. iterate over the list at each level and make sure each level is sorted.
	fmt.Println("stage 4: verifying each level is sorted")
	checkLevelsSorted(t, s)
}

func TestRemoveOne(t *testing.T) {
	const n = 1000

	// 1. create n random KeyType values and add them to a ConcurrentSkipList.
	fmt.Println("stage 1: creating", n, "random KeyType values and adding them")
	values := randValues(n)
	s := NewConcurrentSkipList[KeyType, struct{}](0.5)
	for _, v := range values {
		s.Add(v, struct{}{})
	}

	// 2. remove a single value.
	fmt.Println("stage 2: removing a single value")
	target := values[0]
	if !assert.True(t, s.Remove(target)) {
		return
	}

	// 3. the removed value should no longer be present, everything else should.
	fmt.Println("stage 3: checking removed value is gone and the rest remain")
	_, ok := s.Get(target)
	assert.False(t, ok)
	checkContains(t, s, values[1:])

	// 4. removing the same value again should fail.
	fmt.Println("stage 4: removing the same value again should fail")
	assert.False(t, s.Remove(target))

	// 5. verify each level is still sorted.
	fmt.Println("stage 5: verifying each level is sorted")
	checkLevelsSorted(t, s)
}

func TestRemoveMany(t *testing.T) {
	const n = 1000

	// 1. create n random KeyType values and add them to a ConcurrentSkipList.
	fmt.Println("stage 1: creating", n, "random KeyType values and adding them")
	values := randValues(n)
	s := NewConcurrentSkipList[KeyType, struct{}](0.5)
	for _, v := range values {
		s.Add(v, struct{}{})
	}

	// 2. remove every other value.
	fmt.Println("stage 2: removing every other value")
	var removed, remaining []KeyType
	for i, v := range values {
		if i%2 == 0 {
			removed = append(removed, v)
			if !assert.True(t, s.Remove(v)) {
				return
			}
		} else {
			remaining = append(remaining, v)
		}
	}

	// 3. removed values should be gone, remaining values should still be present.
	fmt.Println("stage 3: checking removed values are gone and remaining values are present")
	checkNotContains(t, s, removed)
	checkContains(t, s, remaining)

	// 4. verify each level is still sorted.
	fmt.Println("stage 4: verifying each level is sorted")
	checkLevelsSorted(t, s)
}

func TestRemoveAll(t *testing.T) {
	const n = 1000

	// 1. create n random KeyType values and add them to a ConcurrentSkipList.
	fmt.Println("stage 1: creating", n, "random KeyType values and adding them")
	values := randValues(n)
	s := NewConcurrentSkipList[KeyType, struct{}](0.5)
	for _, v := range values {
		s.Add(v, struct{}{})
	}

	// 2. remove all values.
	fmt.Println("stage 2: removing all values")
	for _, v := range values {
		if !assert.True(t, s.Remove(v)) {
			return
		}
	}

	// 3. no value should be present, and the list should be empty.
	fmt.Println("stage 3: checking no value remains and the list is empty")
	checkNotContains(t, s, values)
	checkEmpty(t, s)

	// 4. verify each level is still sorted (trivially true when empty).
	fmt.Println("stage 4: verifying each level is sorted")
	checkLevelsSorted(t, s)
}

func TestConcurrentAddContainsAndLevelsSorted(t *testing.T) {
	const n = 100_000
	nProcs := runtime.GOMAXPROCS(0)

	// 1. create n random Int64 (KeyType) values.
	fmt.Printf("stage 1: creating %d random KeyType values\n", n)
	values := randValues(n)

	// 2. add these values concurrently using nProcs goroutines.
	fmt.Printf("stage 2: adding values with %d goroutines\n", nProcs)
	s := NewConcurrentSkipList[KeyType, struct{}](0.5)
	var wg sync.WaitGroup
	for p := 0; p < nProcs; p++ {
		wg.Add(1)
		go func(start int) {
			defer wg.Done()
			// Each goroutine takes a strided slice of the values.
			for i := start; i < len(values); i += nProcs {
				s.Add(values[i], struct{}{})
			}
		}(p)
	}
	wg.Wait()

	// 3. perform a contains on all of these values.
	fmt.Println("stage 3: checking Contains for every value")
	checkContains(t, s, values)

	// 4. iterate over the list at each level and make sure each level is sorted.
	fmt.Println("stage 4: verifying each level is sorted")
	checkLevelsSorted(t, s)
}

func TestConcurrentRemoveAll(t *testing.T) {
	const n = 100_000
	nProcs := runtime.GOMAXPROCS(0)

	// 1. create n random KeyType values and add them to a ConcurrentSkipList.
	fmt.Printf("stage 1: creating %d random KeyType values and adding them\n", n)
	values := randValues(n)
	s := NewConcurrentSkipList[KeyType, struct{}](0.5)
	for _, v := range values {
		s.Add(v, struct{}{})
	}

	// 2. remove these values concurrently using nProcs goroutines.
	fmt.Printf("stage 2: removing values with %d goroutines\n", nProcs)
	var removedCount atomic.Int64
	var wg sync.WaitGroup
	for p := 0; p < nProcs; p++ {
		wg.Add(1)
		go func(start int) {
			defer wg.Done()
			// Each goroutine takes a strided slice of the values.
			var local int64
			for i := start; i < len(values); i += nProcs {
				if s.Remove(values[i]) {
					local++
				}
			}
			removedCount.Add(local)
		}(p)
	}
	wg.Wait()

	// 3. every value should have been removed exactly once.
	fmt.Println("stage 3: checking every value was removed exactly once")
	assert.Equal(t, int64(n), removedCount.Load())

	// 4. no value should be present, and the list should be empty.
	fmt.Println("stage 4: checking no value remains and the list is empty")
	checkNotContains(t, s, values)
	checkEmpty(t, s)

	// 5. verify each level is still sorted (trivially true when empty).
	fmt.Println("stage 5: verifying each level is sorted")
	checkLevelsSorted(t, s)
}

func TestZeroValuedKey(t *testing.T) {
	s := NewConcurrentSkipList[KeyType, struct{}](0.5)

	if _, ok := s.Get(0); !assert.False(t, ok, "empty list must not contain the zero key") {
		return
	}

	if !assert.True(t, s.Add(0, struct{}{}), "Add of the zero key must succeed") {
		return
	}
	_, ok := s.Get(0)
	assert.True(t, ok, "zero key must be present after Add")

	assert.False(t, s.Add(0, struct{}{}), "re-adding the zero key must report duplicate")

	for _, v := range []KeyType{-5, 5} {
		assert.True(t, s.Add(v, struct{}{}))
	}
	assert.True(t, s.Remove(0), "zero key must be removable")

	_, ok = s.Get(0)
	assert.False(t, ok, "zero key must be gone after Remove")
	for _, v := range []KeyType{-5, 5} {
		_, ok := s.Get(v)
		assert.True(t, ok, "neighbour %d must survive", v)
	}
}
