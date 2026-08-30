package memtable

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"
)

// testChunkSize is far below minChunkSize so a handful of hand-outs crosses a
// chunk boundary: the growth path is what most of these tests are about.
const testChunkSize = 256

// shardOffset is where buf starts inside shard s's current chunk.
func shardOffset(t *testing.T, s *arenaShard, buf []byte) int {
	t.Helper()

	c := s.cur.Load()
	if c == nil {
		t.Fatal("the shard has no chunk yet")
	}

	base := unsafe.Pointer(unsafe.SliceData(c.region))
	got := unsafe.Pointer(unsafe.SliceData(buf))
	off := int(uintptr(got) - uintptr(base))

	if off < 0 || off+len(buf) > len(c.region) {
		t.Fatalf("hand-out [%d, %d) is outside the chunk of %d bytes",
			off, off+len(buf), len(c.region))
	}
	return off
}

// chunkCount is how many chunks a shard has taken.
func chunkCount(s *arenaShard) int {
	var n int
	for c := s.cur.Load(); c != nil; c = c.prev {
		n++
	}
	return n
}

// newUnstripedArena is the single-shard arena the small tests want: no local
// index in play, so hand-outs are contiguous and the assertions can be exact.
func newUnstripedArena(t *testing.T, chunk int64) *arena {
	t.Helper()

	a := newArena(chunk, 1)
	if len(a.shards) != 1 {
		t.Fatalf("built %d shards, want 1", len(a.shards))
	}
	t.Cleanup(a.close)
	return a
}

func TestArenaAllocDistinct(t *testing.T) {
	a := newUnstripedArena(t, testChunkSize)

	sizes := []int{1, 7, 64, 3, 8}

	var (
		wantOff int
		regions [][]byte
	)
	for _, n := range sizes {
		buf := a.Alloc(n)
		if len(buf) != n {
			t.Errorf("Alloc(%d): len = %d", n, len(buf))
		}
		if cap(buf) != n {
			t.Errorf("Alloc(%d): cap = %d, want %d", n, cap(buf), n)
		}
		if got := shardOffset(t, a.shards[0], buf); got != wantOff {
			t.Errorf("Alloc(%d) landed at %d, want %d: hand-outs must be contiguous",
				n, got, wantOff)
		}

		wantOff += n
		regions = append(regions, buf)
	}

	// Writing one region must not disturb any other.
	for i, buf := range regions {
		for j := range buf {
			buf[j] = byte(i + 1)
		}
	}
	for i, buf := range regions {
		for j, b := range buf {
			if want := byte(i + 1); b != want {
				t.Fatalf("region %d byte %d = %d, want %d: hand-outs overlap",
					i, j, b, want)
			}
		}
	}
}

// TestArenaGrowsChunks: a shard that fills up takes another chunk instead of
// reporting the arena full, and its earlier hand-outs keep working.
func TestArenaGrowsChunks(t *testing.T) {
	a := newUnstripedArena(t, testChunkSize)

	const n = 64
	perChunk := testChunkSize / n

	// Exactly one chunk's worth, so the next alloc has to grow.
	var first [][]byte
	for range perChunk {
		buf := a.Alloc(n)
		for i := range buf {
			buf[i] = 0xAA
		}
		first = append(first, buf)
	}

	if got := chunkCount(a.shards[0]); got != 1 {
		t.Fatalf("the shard holds %d chunks after one chunk's worth, want 1", got)
	}
	if got, want := a.reserved.Load(), int64(testChunkSize); got != want {
		t.Errorf("reserved = %d, want %d", got, want)
	}

	buf := a.Alloc(n)
	if got := chunkCount(a.shards[0]); got != 2 {
		t.Errorf("the shard holds %d chunks, want 2", got)
	}
	if got, want := a.reserved.Load(), int64(2*testChunkSize); got != want {
		t.Errorf("reserved = %d, want %d", got, want)
	}
	if got := shardOffset(t, a.shards[0], buf); got != 0 {
		t.Errorf("the first hand-out of a fresh chunk landed at %d, want 0", got)
	}

	// Writing the new chunk must not touch what the old one handed out.
	for i := range buf {
		buf[i] = 0xBB
	}
	for i, old := range first {
		for j, b := range old {
			if b != 0xAA {
				t.Fatalf("hand-out %d byte %d = %#x after the shard grew, want 0xAA",
					i, j, b)
			}
		}
	}
}

// TestArenaOversizedEntry: an entry too big for a whole chunk gets one of its
// own. Defensive — entries stop at ~64 KiB and a chunk starts at minChunkSize.
func TestArenaOversizedEntry(t *testing.T) {
	a := newUnstripedArena(t, testChunkSize)

	const n = 3*testChunkSize + 7

	buf := a.Alloc(n)
	if len(buf) != n {
		t.Errorf("len = %d, want %d", len(buf), n)
	}
	if got := a.reserved.Load(); got < int64(n) {
		t.Errorf("reserved = %d, under the %d bytes handed out", got, n)
	}

	for i := range buf {
		buf[i] = byte(i)
	}
	for i, b := range buf {
		if want := byte(i); b != want {
			t.Fatalf("byte %d = %d, want %d", i, b, want)
		}
	}
}

// TestArenaClose: the memory comes back, once.
func TestArenaClose(t *testing.T) {
	a := newArena(testChunkSize, 1)

	for range 8 {
		a.Alloc(64)
	}
	if got := a.reserved.Load(); got == 0 {
		t.Fatal("reserved = 0 after allocating, want the chunks it took")
	}

	a.close()

	if got := a.reserved.Load(); got != 0 {
		t.Errorf("reserved = %d after close(), want 0: a chunk was not freed", got)
	}

	// Allocating from freed memory is a bug in the caller, not a value the
	// arena can return.
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Alloc on a closed arena returned, want a panic")
			}
		}()
		a.Alloc(1)
	}()

	a.close()
	if got := a.reserved.Load(); got != 0 {
		t.Errorf("reserved = %d after a second close(), want 0", got)
	}
}

func TestShardCount(t *testing.T) {
	for _, tc := range []struct {
		requested int
		want      int
	}{
		{8, 8},
		{12, 8},
		{1, 1},
		{0, 1},
		{-1, 1},
	} {
		if got := shardCount(tc.requested); got != tc.want {
			t.Errorf("shardCount(%d) = %d, want %d", tc.requested, got, tc.want)
		}
	}
}

func TestDefaultChunkSize(t *testing.T) {
	a := newArena(0, 0)
	defer a.close()

	if got := a.chunkSize; got != DefaultChunkSize {
		t.Errorf("chunkSize = %d, want the default of %d", got, int64(DefaultChunkSize))
	}
	if DefaultChunkSize%cacheLineSize != 0 {
		t.Errorf("DefaultChunkSize = %d, not a whole number of cache lines", int64(DefaultChunkSize))
	}
	// A chunk has to clear one maximal entry without growing.
	if DefaultChunkSize <= 1<<16+256 {
		t.Errorf("DefaultChunkSize = %d, too small for one entry", int64(DefaultChunkSize))
	}
}

func TestArenaShardsAreDisjoint(t *testing.T) {
	const shards = 8

	a := newArena(testChunkSize, shards)
	defer a.close()

	if len(a.shards) != shards {
		t.Fatalf("built %d shards, want %d", len(a.shards), shards)
	}
	if got, want := a.mask, int64(shards-1); got != want {
		t.Errorf("mask = %d, want %d", got, want)
	}

	if got := a.reserved.Load(); got != 0 {
		t.Errorf("reserved = %d on a fresh arena, want 0", got)
	}

	// grow rather than Alloc, so this reaches every shard rather than
	// whichever one the local index picks.
	for i, s := range a.shards {
		buf := a.grow(s, testChunkSize)
		for j := range buf {
			buf[j] = byte(i + 1)
		}
	}
	for i, s := range a.shards {
		region := s.cur.Load().region
		if len(region)%cacheLineSize != 0 {
			t.Errorf("shard %d holds a chunk of %d bytes, not a whole number of cache lines",
				i, len(region))
		}
		for j, b := range region {
			if want := byte(i + 1); b != want {
				t.Fatalf("shard %d byte %d = %d, want %d: chunks overlap", i, j, b, want)
			}
		}
	}

	if got, want := a.reserved.Load(), int64(shards*testChunkSize); got != want {
		t.Errorf("reserved = %d, want %d", got, want)
	}
}

// TestArenaConcurrentAlloc: every goroutine fills what it was given with its
// own byte, and once they are done no region may hold anyone else's. The chunks
// are small enough that the writers spend the test crossing chunk boundaries.
func TestArenaConcurrentAlloc(t *testing.T) {
	const (
		allocsPerThread = 2000
		allocSize       = 24
	)

	numThreads := runtime.GOMAXPROCS(0)
	a := newArena(testChunkSize, 0)
	defer a.close()

	handedOut := make([][][]byte, numThreads)

	var wg sync.WaitGroup
	for id := range numThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()

			mine := make([][]byte, 0, allocsPerThread)
			for range allocsPerThread {
				buf := a.Alloc(allocSize)
				for i := range buf {
					buf[i] = byte(id + 1)
				}
				mine = append(mine, buf)
			}
			handedOut[id] = mine
		}()
	}
	wg.Wait()

	// Checked only after every writer is done, so a clobbered region shows
	// up.
	for id, mine := range handedOut {
		for n, buf := range mine {
			for i, b := range buf {
				if want := byte(id + 1); b != want {
					t.Fatalf("thread %d alloc %d byte %d = %d, want %d: regions overlap",
						id, n, i, b, want)
				}
			}
		}
	}

	if want := int64(numThreads * allocsPerThread * allocSize); a.reserved.Load() < want {
		t.Errorf("reserved = %d, under the %d bytes handed out", a.reserved.Load(), want)
	}
}

// TestArenaRealisticChunks is the growth path at the scale it runs at in
// production: chunks of tens to hundreds of kilobytes rather than the 256-byte
// ones the unit tests use, every shard in play, and enough entry-sized hand-outs
// that each arena works its way through several chunks.
func TestArenaRealisticChunks(t *testing.T) {
	const (
		entrySize   = benchKeyLen + entryOverhead + benchValueLen
		wantChunks  = 6 // at least this many chunks over the whole arena
		minPerChunk = 4 // sanity: a chunk holds many entries at these sizes
	)

	for _, chunk := range []int64{64 << 10, 128 << 10, 256 << 10} {
		t.Run(fmt.Sprintf("chunk=%dKiB", chunk>>10), func(t *testing.T) {
			a := newArena(chunk, 0)
			defer a.close()

			if chunk/entrySize < minPerChunk {
				t.Fatalf("a chunk of %d holds only %d entries", chunk, chunk/entrySize)
			}

			// Sized off the chunk, not the shard count, so every
			// case crosses the same number of boundaries however
			// many shards this machine has.
			numThreads := runtime.GOMAXPROCS(0)
			total := int(wantChunks * chunk / entrySize)
			perThread := total/numThreads + 1

			handedOut := make([][][]byte, numThreads)

			var wg sync.WaitGroup
			for id := range numThreads {
				wg.Add(1)
				go func() {
					defer wg.Done()

					mine := make([][]byte, 0, perThread)
					for range perThread {
						buf := a.Alloc(entrySize)
						for i := range buf {
							buf[i] = byte(id + 1)
						}
						mine = append(mine, buf)
					}
					handedOut[id] = mine
				}()
			}
			wg.Wait()

			for id, mine := range handedOut {
				for n, buf := range mine {
					for i, b := range buf {
						if want := byte(id + 1); b != want {
							t.Fatalf("thread %d alloc %d byte %d = %d, want %d: regions overlap",
								id, n, i, b, want)
						}
					}
				}
			}

			// The counter and the lists have to tell the same story.
			var (
				chunks int
				mapped int64
			)
			for _, s := range a.shards {
				for c := s.cur.Load(); c != nil; c = c.prev {
					chunks++
					mapped += int64(len(c.region))
				}
			}
			if got := a.reserved.Load(); got != mapped {
				t.Errorf("reserved = %d, but the shards hold %d bytes of chunk", got, mapped)
			}
			if handed := int64(numThreads*perThread) * entrySize; mapped < handed {
				t.Errorf("the arena mapped %d bytes for %d handed out", mapped, handed)
			}
			if chunks < wantChunks {
				t.Errorf("the arena took %d chunks of %d bytes, want at least %d: it is not growing",
					chunks, chunk, wantChunks)
			}

			a.close()
			if got := a.reserved.Load(); got != 0 {
				t.Errorf("reserved = %d after close(), want 0: %d chunks were not all freed", got, chunks)
			}
		})
	}
}

// TestArenaStripesAcrossShards: the local index spreads writers over the
// shards rather than piling them onto shard 0.
func TestArenaStripesAcrossShards(t *testing.T) {
	numThreads := runtime.GOMAXPROCS(0)
	if numThreads < 2 {
		t.Skip("striping needs more than one P")
	}

	a := newArena(testChunkSize, 0)
	defer a.close()

	if len(a.shards) < 2 {
		t.Fatalf("built %d shards, want at least 2", len(a.shards))
	}

	var wg sync.WaitGroup
	for range numThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5000 {
				a.Alloc(64)
			}
		}()
	}
	wg.Wait()

	var touched int
	for _, s := range a.shards {
		if s.cur.Load() != nil {
			touched++
		}
	}
	if touched < 2 {
		t.Errorf("only %d of %d shards were written: the local index is not striping",
			touched, len(a.shards))
	}
}
