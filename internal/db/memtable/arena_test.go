package memtable

import (
	"runtime"
	"slices"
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

	a := newArenaWithChunkSize(chunk, 1)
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
		buf, used := a.alloc(n)
		if buf == nil {
			t.Fatalf("alloc(%d): nil", n)
		}
		if len(buf) != n {
			t.Errorf("alloc(%d): len = %d", n, len(buf))
		}
		if cap(buf) != n {
			t.Errorf("alloc(%d): cap = %d, want %d", n, cap(buf), n)
		}
		if got := shardOffset(t, a.shards[0], buf); got != wantOff {
			t.Errorf("alloc(%d) landed at %d, want %d: hand-outs must be contiguous",
				n, got, wantOff)
		}

		wantOff += n
		regions = append(regions, buf)

		if used != int64(wantOff) {
			t.Errorf("alloc(%d) reported %d bytes used, want %d", n, used, wantOff)
		}
		if got := a.used(); got != int64(wantOff) {
			t.Errorf("used() = %d, want %d", got, wantOff)
		}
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
		buf, _ := a.alloc(n)
		if buf == nil {
			t.Fatal("alloc: nil, the arena grows on demand")
		}
		for i := range buf {
			buf[i] = 0xAA
		}
		first = append(first, buf)
	}

	if got := chunkCount(a.shards[0]); got != 1 {
		t.Fatalf("the shard holds %d chunks after one chunk's worth, want 1", got)
	}
	if got, want := a.reserved(), int64(testChunkSize); got != want {
		t.Errorf("reserved() = %d, want %d", got, want)
	}

	buf, used := a.alloc(n)
	if buf == nil {
		t.Fatal("alloc past the first chunk: nil, the shard should have grown")
	}
	if got := chunkCount(a.shards[0]); got != 2 {
		t.Errorf("the shard holds %d chunks, want 2", got)
	}
	if got, want := a.reserved(), int64(2*testChunkSize); got != want {
		t.Errorf("reserved() = %d, want %d", got, want)
	}
	if want := int64((perChunk + 1) * n); used != want {
		t.Errorf("alloc reported %d bytes used, want %d", used, want)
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

	buf, used := a.alloc(n)
	if buf == nil {
		t.Fatal("alloc of more than a chunk: nil")
	}
	if len(buf) != n {
		t.Errorf("len = %d, want %d", len(buf), n)
	}
	if used != int64(n) {
		t.Errorf("used = %d, want %d", used, n)
	}
	if got := a.reserved(); got < int64(n) {
		t.Errorf("reserved() = %d, under the %d bytes handed out", got, n)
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

func TestArenaZeroAlloc(t *testing.T) {
	a := newUnstripedArena(t, testChunkSize)

	buf, used := a.alloc(0)
	if buf == nil || len(buf) != 0 {
		t.Errorf("alloc(0) = %v, want an empty region", buf)
	}
	if used != 0 {
		t.Errorf("alloc(0) reported %d bytes used, want 0", used)
	}
	if got := a.reserved(); got != 0 {
		t.Errorf("reserved() = %d after alloc(0), want 0", got)
	}
}

// TestArenaClose: the memory comes back, once.
func TestArenaClose(t *testing.T) {
	a := newArenaWithChunkSize(testChunkSize, 1)

	for range 8 {
		if buf, _ := a.alloc(64); buf == nil {
			t.Fatal("alloc: nil")
		}
	}
	if got := a.reserved(); got == 0 {
		t.Fatal("reserved() = 0 after allocating, want the chunks it took")
	}

	a.close()

	if got := a.reserved(); got != 0 {
		t.Errorf("reserved() = %d after close(), want 0: a chunk was not freed", got)
	}
	if buf, _ := a.alloc(1); buf != nil {
		t.Error("alloc on a closed arena: got a region, want nil")
	}
	// used() is history: closing does not unsay what was handed out.
	if got, want := a.used(), int64(8*64); got != want {
		t.Errorf("used() = %d after close(), want %d", got, want)
	}

	a.close()
	if got := a.reserved(); got != 0 {
		t.Errorf("reserved() = %d after a second close(), want 0", got)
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

func TestChunkSize(t *testing.T) {
	const mib = 1 << 20

	for _, tc := range []struct {
		budget int64
		shards int
		want   int64
	}{
		{64 * mib, 8, 8 * mib},
		{64 * mib, 1, 64 * mib},
		{8 * mib, 32, minChunkSize},
		{1024, 8, minChunkSize},
		{0, 8, minChunkSize},
	} {
		got := chunkSize(tc.budget, tc.shards)
		if got != tc.want {
			t.Errorf("chunkSize(%d, %d) = %d, want %d", tc.budget, tc.shards, got, tc.want)
		}
		if got%cacheLineSize != 0 {
			t.Errorf("chunkSize(%d, %d) = %d, not a whole number of cache lines",
				tc.budget, tc.shards, got)
		}
	}

	// A chunk has to clear one maximal entry.
	if minChunkSize <= 1<<16+256 {
		t.Errorf("minChunkSize = %d, too small for one entry", int64(minChunkSize))
	}
}

func TestArenaShardsAreDisjoint(t *testing.T) {
	const shards = 8

	a := newArenaWithChunkSize(testChunkSize, shards)
	defer a.close()

	if len(a.shards) != shards {
		t.Fatalf("built %d shards, want %d", len(a.shards), shards)
	}
	if got, want := a.mask, int64(shards-1); got != want {
		t.Errorf("mask = %d, want %d", got, want)
	}

	if got := a.reserved(); got != 0 {
		t.Errorf("reserved() = %d on a fresh arena, want 0", got)
	}

	// grow rather than alloc, so this reaches every shard rather than
	// whichever one the local index picks.
	for i, s := range a.shards {
		buf := a.grow(s, testChunkSize)
		if buf == nil {
			t.Fatalf("shard %d: could not take a chunk", i)
		}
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

	if got, want := a.reserved(), int64(shards*testChunkSize); got != want {
		t.Errorf("reserved() = %d, want %d", got, want)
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
	a := newArenaWithChunkSize(testChunkSize, 0)
	defer a.close()

	handedOut := make([][][]byte, numThreads)
	totals := make([][]int64, numThreads)

	var wg sync.WaitGroup
	for id := range numThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()

			mine := make([][]byte, 0, allocsPerThread)
			seen := make([]int64, 0, allocsPerThread)
			for range allocsPerThread {
				buf, used := a.alloc(allocSize)
				if buf == nil {
					t.Errorf("thread %d: alloc returned nil", id)
					return
				}
				for i := range buf {
					buf[i] = byte(id + 1)
				}
				mine = append(mine, buf)
				seen = append(seen, used)
			}
			handedOut[id] = mine
			totals[id] = seen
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

	want := int64(numThreads * allocsPerThread * allocSize)

	// The totals are batched, so they repeat and none is exact. What must
	// hold: no writer is told about a byte that was not handed out, and the
	// lag stays inside one unflushed quantum per shard.
	var seen []int64
	for _, ts := range totals {
		seen = append(seen, ts...)
	}
	slices.Sort(seen)

	if len(seen) > 0 && seen[len(seen)-1] > want {
		t.Errorf("an alloc reported %d bytes used, over the %d handed out: the total overcounts",
			seen[len(seen)-1], want)
	}
	if len(seen) > 0 {
		if lag := want - seen[len(seen)-1]; lag > a.usedSlack() {
			t.Errorf("the last alloc reported %d bytes used, %d behind the %d handed out: more than the %d of slack",
				seen[len(seen)-1], lag, want, a.usedSlack())
		}
	}

	if got := a.used(); got != want {
		t.Errorf("used() = %d, want %d", got, want)
	}
	if got := a.reserved(); got < want {
		t.Errorf("reserved() = %d, under the %d bytes handed out", got, want)
	}
}

// TestArenaStripesAcrossShards: the local index spreads writers over the
// shards rather than piling them onto shard 0.
func TestArenaStripesAcrossShards(t *testing.T) {
	numThreads := runtime.GOMAXPROCS(0)
	if numThreads < 2 {
		t.Skip("striping needs more than one P")
	}

	a := newArenaWithChunkSize(testChunkSize, 0)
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
				if buf, _ := a.alloc(64); buf == nil {
					t.Error("alloc returned nil")
					return
				}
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
