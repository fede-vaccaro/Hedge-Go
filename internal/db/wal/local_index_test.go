package wal

import (
	"runtime"
	"runtime/debug"
	"testing"
)

// pinLocalIndexPool makes the index deterministic for one test: one P means
// every Get and Put hits the same pool shard, and no GC means nothing empties
// the pool in between. Neither holds in production, hence the hint
func pinLocalIndexPool(t *testing.T) {
	t.Helper()

	prevProcs := runtime.GOMAXPROCS(1)
	prevGC := debug.SetGCPercent(-1)
	t.Cleanup(func() {
		debug.SetGCPercent(prevGC)
		runtime.GOMAXPROCS(prevProcs)
	})
}

// drainLocalIndexPool consumes every index the pool can reach. An empty pool
// mints an unassigned one, which is the loop's stop condition
func drainLocalIndexPool() {
	for *indexPool.Get().(*int64) != unassignedIndex {
	}
}

func TestLocalIndexIsDistinctWhileHeld(t *testing.T) {
	pinLocalIndexPool(t)
	drainLocalIndexPool()

	const nIndices = 32

	held := make([]*int64, nIndices)
	seen := make(map[int64]int, nIndices)
	for i := range held {
		held[i] = acquireLocalIndex()
		if prev, dup := seen[*held[i]]; dup {
			t.Fatalf("acquire %d handed out index %d, already held by acquire %d", i, *held[i], prev)
		}
		seen[*held[i]] = i
	}

	for _, idx := range held {
		releaseLocalIndex(idx)
	}
}

func TestLocalIndexSurvivesAnEmptiedPool(t *testing.T) {
	pinLocalIndexPool(t)
	drainLocalIndexPool()

	idx := acquireLocalIndex()
	releaseLocalIndex(idx)

	// The affinity is lost, but nothing may carry the unassigned marker out
	debug.SetGCPercent(100)
	runtime.GC()

	next := acquireLocalIndex()
	defer releaseLocalIndex(next)
	if *next == unassignedIndex {
		t.Fatal("acquire returned an unassigned index after the pool was emptied")
	}
	if *next < 0 {
		t.Fatalf("index is %d, want a counter value", *next)
	}
}

func TestFileForCyclesThroughTheSlot(t *testing.T) {
	const nFiles = 3

	w := newTestWAL(t, Config{BasePath: t.TempDir(), NThreads: nFiles})

	seen := make(map[int]bool, nFiles)
	for idx := range int64(nFiles * 3) {
		got := w.fileFor(idx)
		if want := int(idx) % nFiles; got != want {
			t.Fatalf("fileFor(%d) is %d, want %d", idx, got, want)
		}
		seen[got] = true
	}

	if len(seen) != nFiles {
		t.Fatalf("indices reached %d of the %d files", len(seen), nFiles)
	}
}
