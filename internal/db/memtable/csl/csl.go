package csl

import (
	"math/rand/v2"
	"runtime"
	"sync"
)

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

// ConcurrentSkiplist is a lock-free-read, lock-on-write skiplist of versioned
// entries: the key is (user key ascending, seqNr descending), so every write of
// a key is its own entry and the newest sorts first.
//
// Keys and values are copied into the allocator on the way in, and everything
// the read path hands back borrows from it.
type ConcurrentSkiplist struct {
	head  *node
	tail  *node
	alloc Allocator
	p     float32
}

func NewConcurrentSkipList(p float32, alloc Allocator) *ConcurrentSkiplist {
	if p <= 0 || p > 1.0 {
		panic("invalid p")
	}
	if alloc == nil {
		panic("nil allocator")
	}

	tail := newNode(alloc, nil, 0, 0, nil, int(maxLevel))
	tail.setFullyLinked()

	head := newNode(alloc, nil, 0, 0, nil, int(maxLevel))
	head.setFullyLinked()

	lSentinelNexts := head.getNexts()
	for i := range lSentinelNexts {
		lSentinelNexts[i].Store(tail)
	}

	return &ConcurrentSkiplist{
		head:  head,
		tail:  tail,
		alloc: alloc,
		p:     p,
	}
}

func (s *ConcurrentSkiplist) findNode(
	key []byte,
	seq uint64,
	preds *[numLevels]*node,
	succs *[numLevels]*node) int32 {

	var lFound int32 = -1
	var pred *node = s.head

	for layer := maxLevel; layer >= 0; layer-- {
		var curr *node = pred.nextAt(layer)
		for curr == s.head || (curr != s.tail && curr.less(key, seq)) {
			pred = curr
			curr = pred.nextAt(layer)
		}
		if curr != s.head && curr != s.tail && lFound == -1 && curr.eq(key, seq) {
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

// Add stores one version of key, reporting false if (key, seq) was already
// there. Both key and value are copied; tag is stored alongside the value and
// means nothing here.
func (s *ConcurrentSkiplist) Add(key []byte, seq uint64, tag byte, value []byte) bool {
	return s.AddWithAllocator(s.alloc, key, seq, tag, value)
}

func (s *ConcurrentSkiplist) AddWithAllocator(alloc Allocator, key []byte, seq uint64, tag byte, value []byte) bool {
	var (
		preds = [numLevels]*node{}
		succs = [numLevels]*node{}
	)

	topLayer := randLevel(s.p)

	for {
		lFound := s.findNode(key, seq, &preds, &succs)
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
			pred        *node = nil
			succ        *node = nil
			prevPred    *node = nil
			valid             = true
			locked            = [numLevels]*sync.Mutex{}
			countLocked       = 0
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

		newNode := newNode(alloc, key, seq, tag, value, int(topLayer))

		for layer := int32(0); layer <= topLayer; layer++ {
			newNode.nextPtrAt(layer).Store(succs[layer])
			preds[layer].nextPtrAt(layer).Store(newNode)
		}

		newNode.setFullyLinked()
		unlock(&locked, countLocked)
		return true
	}
}

func (s *ConcurrentSkiplist) Remove(key []byte, seq uint64) bool {
	var (
		nodeToDelete *node = nil
		isMarked           = false
		topLayer     int32 = -1
		preds              = [numLevels]*node{}
		succs              = [numLevels]*node{}
	)

	for {
		lFound := s.findNode(key, seq, &preds, &succs)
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
			pred        *node = nil
			succ        *node = nil
			prevPred    *node = nil
			valid             = true
			locked            = [numLevels]*sync.Mutex{}
			countLocked       = 0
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

// Get returns the tag and value stored at exactly (key, seq), borrowed from
// the allocator. The newest version of a key is a SeekGE with seq = MaxUint64.
func (s *ConcurrentSkiplist) Get(key []byte, seq uint64) (byte, []byte, bool) {
	var (
		preds = [numLevels]*node{}
		succs = [numLevels]*node{}
	)

	lFound := s.findNode(key, seq, &preds, &succs)
	if lFound == -1 {
		return 0, nil, false
	}

	n := succs[lFound]
	flags := n.getFlags()

	found := ((flags & flagFullyLinked) > 0) && ((flags & flagMarked) == 0)
	if !found {
		return 0, nil, false
	}

	return n.Tag(), n.Value(), true
}
