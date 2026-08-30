package cslbench

import (
	"math/rand/v2"
	"runtime"
	"sync"
)

type Ordered[T any] interface {
	Less(o T) bool
	Eq(o T) bool
}

type KeyType int64

func (v KeyType) Eq(o KeyType) bool {
	return v == o
}

func (v KeyType) Less(o KeyType) bool {
	return v < o
}

const (
	maxLevel  = int32(24)
	numLevels = maxLevel + 1
)

func randLevel(p float32) (level int32) {
	for {
		roll := rand.Float32()
		if roll < p {
			level++
		} else {
			return
		}
		if level == maxLevel {
			return
		}
	}
}

type ConcurrentSkiplist[K Ordered[K], V any] struct {
	head *Node[K, V]
	tail *Node[K, V]
	p    float32
}

func NewConcurrentSkipList[K Ordered[K], V any](p float32) *ConcurrentSkiplist[K, V] {
	if p <= 0 || p > 1.0 {
		panic("invalid p")
	}

	var zero K
	tail := NewNode[K, V](zero, int(maxLevel))
	tail.setFullyLinked()

	head := NewNode[K, V](zero, int(maxLevel))
	head.setFullyLinked()

	lSentinelNexts := head.getNexts()
	for i := range lSentinelNexts {
		lSentinelNexts[i].Store(tail)
	}

	return &ConcurrentSkiplist[K, V]{
		head: head,
		tail: tail,
		p:    p,
	}
}

func (s *ConcurrentSkiplist[K, V]) findNode(
	v K,
	preds *[numLevels]*Node[K, V],
	succs *[numLevels]*Node[K, V]) int32 {

	var lFound int32 = -1
	var pred *Node[K, V] = s.head

	for layer := maxLevel; layer >= 0; layer-- {
		var curr *Node[K, V] = pred.nextAt(layer)
		for curr == s.head || (curr.Key.Less(v) && curr != s.tail) {
			pred = curr
			curr = pred.nextAt(layer)
		}
		if curr != s.head && curr != s.tail && lFound == -1 && v.Eq(curr.Key) {
			lFound = layer
		}
		preds[layer] = pred
		succs[layer] = curr
	}
	return lFound
}

func unlock(locks *[numLevels]*sync.Mutex, count int) {
	for i := range count {
		locks[i].Unlock()
	}
}

func (s *ConcurrentSkiplist[K, V]) Add(k K, value V) bool {
	var (
		preds = [numLevels]*Node[K, V]{}
		succs = [numLevels]*Node[K, V]{}
	)

	topLayer := randLevel(s.p)

	for {
		lFound := s.findNode(k, &preds, &succs)
		if lFound != -1 {
			nodeFound := succs[lFound]
			nodeFlags := nodeFound.getFlags()

			if (nodeFlags & flagMarked) == 0 {
				for (nodeFlags & flagFullyLinked) == 0 {
					runtime.Gosched()
					nodeFlags = nodeFound.getFlags()
				}
				return false
			}
			continue
		}

		var (
			pred        *Node[K, V] = nil
			succ        *Node[K, V] = nil
			prevPred    *Node[K, V] = nil
			valid                   = true
			locked                  = [numLevels]*sync.Mutex{}
			countLocked             = 0
		)

		for layer := int32(0); valid && (layer <= topLayer); layer++ {
			pred = preds[layer]
			succ = succs[layer]
			if pred != prevPred {
				pred.lock.Lock()
				locked[countLocked] = &pred.lock
				countLocked++
				prevPred = pred
			}
			valid = !pred.marked() && !succ.marked() &&
				pred.nextAt(layer) == succ
		}
		if !valid {
			unlock(&locked, countLocked)
			continue
		}

		newNode := NewNode[K, V](k, int(topLayer))
		newNode.Value = value

		for layer := int32(0); layer <= topLayer; layer++ {
			newNode.nextPtrAt(layer).Store(succs[layer])
			preds[layer].nextPtrAt(layer).Store(newNode)
		}

		newNode.setFullyLinked()
		unlock(&locked, countLocked)
		return true
	}
}

func (s *ConcurrentSkiplist[K, V]) Remove(v K) bool {
	var (
		nodeToDelete *Node[K, V] = nil
		isMarked                 = false
		topLayer     int32       = -1
		preds                    = [numLevels]*Node[K, V]{}
		succs                    = [numLevels]*Node[K, V]{}
	)

	for {
		lFound := s.findNode(v, &preds, &succs)
		if !isMarked && (lFound == -1 || !succs[lFound].okToDelete(lFound)) {
			return false
		}

		if !isMarked {
			nodeToDelete = succs[lFound]
			topLayer = int32(nodeToDelete.numNexts) - 1

			nodeToDelete.lock.Lock()
			if nodeToDelete.marked() {
				nodeToDelete.lock.Unlock()
				return false
			}

			nodeToDelete.setMarked()
			isMarked = true
		}

		var (
			pred        *Node[K, V] = nil
			succ        *Node[K, V] = nil
			prevPred    *Node[K, V] = nil
			valid                   = true
			locked                  = [numLevels]*sync.Mutex{}
			countLocked             = 0
		)

		for layer := int32(0); valid && (layer <= topLayer); layer++ {
			pred = preds[layer]
			succ = succs[layer]
			if pred != prevPred {
				pred.lock.Lock()
				prevPred = pred
				locked[countLocked] = &pred.lock
				countLocked++
			}
			valid = !pred.marked() &&
				pred.nextAt(layer) == succ
		}

		if !valid {
			unlock(&locked, countLocked)
			continue
		}

		for layer := topLayer; layer >= 0; layer-- {
			preds[layer].nextPtrAt(layer).Store(nodeToDelete.nextAt(layer))
		}

		nodeToDelete.lock.Unlock()
		unlock(&locked, countLocked)
		return true
	}
}

func (s *ConcurrentSkiplist[K, V]) Get(v K) (V, bool) {
	var (
		zero  V
		preds = [numLevels]*Node[K, V]{}
		succs = [numLevels]*Node[K, V]{}
	)

	lFound := s.findNode(v, &preds, &succs)
	if lFound == -1 {
		return zero, false
	}

	node := succs[lFound]
	flags := node.getFlags()

	found := ((flags & flagFullyLinked) > 0) && ((flags & flagMarked) == 0)
	if !found {
		return zero, false
	}

	return node.Value, true
}
