package memtable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"

	"hedgedb/go/internal/db/keys"
	"hedgedb/go/internal/db/memtable/cslbench"
)

func newTestMemtable(t *testing.T, budget int64) *Memtable {
	t.Helper()

	cfg := DefaultConfig()
	if budget > 0 {
		cfg.MemoryBudget = budget
	}

	m, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The arena is C memory the collector cannot reclaim.
	t.Cleanup(m.Close)
	return m
}

// testKey spreads i over the key space with a Fibonacci-hashing multiply, the
// same trick cslbench/compare_test.go uses, so insertion order is not sorted
// order.
func testKey(i int) []byte {
	k := make([]byte, 16)
	binary.BigEndian.PutUint64(k, uint64(i)*0x9E3779B97F4A7C15)
	binary.BigEndian.PutUint64(k[8:], uint64(i))
	return k
}

func testValue(i int) []byte {
	return fmt.Appendf(nil, "value-%d", i)
}

// mustPut puts and returns the arena's running total.
func mustPut(t *testing.T, m *Memtable, key, value []byte, seqNr uint64, kind Kind) int64 {
	t.Helper()

	used, err := m.Put(key, value, seqNr, kind)
	if err != nil {
		t.Fatalf("Put(%q, seq=%d): %v", key, seqNr, err)
	}
	return used
}

func TestPutGet(t *testing.T) {
	m := newTestMemtable(t, 0)

	const n = 1000
	for i := range n {
		mustPut(t, m, testKey(i), testValue(i), uint64(i), KindValue)
	}

	if got := m.Len(); got != n {
		t.Errorf("Len() = %d, want %d", got, n)
	}

	for i := range n {
		value, kind, found := m.Get(testKey(i))
		if !found {
			t.Fatalf("Get(key %d): not found", i)
		}
		if kind != KindValue {
			t.Errorf("Get(key %d): kind = %v, want %v", i, kind, KindValue)
		}
		if want := testValue(i); !bytes.Equal(value, want) {
			t.Errorf("Get(key %d) = %q, want %q", i, value, want)
		}
	}
}

func TestGetMissing(t *testing.T) {
	m := newTestMemtable(t, 0)

	// An empty memtable: the seek runs straight off the end of the list.
	if _, _, found := m.Get(testKey(0)); found {
		t.Fatal("Get on an empty memtable reported found")
	}

	for i := range 100 {
		mustPut(t, m, testKey(i), testValue(i), uint64(i), KindValue)
	}

	// Absent keys, so the seek lands on a neighbour instead of the end.
	for i := 100; i < 200; i++ {
		if _, _, found := m.Get(testKey(i)); found {
			t.Fatalf("Get(absent key %d) reported found", i)
		}
	}
}

func TestNewestVersionWins(t *testing.T) {
	m := newTestMemtable(t, 0)

	key := []byte("the-key")

	// Written out of seqNr order on purpose: ordering is the skiplist's job,
	// not the caller's.
	for _, seqNr := range []uint64{3, 1, 7, 2, 5} {
		mustPut(t, m, key, fmt.Appendf(nil, "v%d", seqNr), seqNr, KindValue)
	}

	value, kind, found := m.Get(key)
	if !found {
		t.Fatal("Get: not found")
	}
	if kind != KindValue {
		t.Errorf("kind = %v, want %v", kind, KindValue)
	}
	if want := []byte("v7"); !bytes.Equal(value, want) {
		t.Errorf("Get = %q, want %q — the newest version should win", value, want)
	}

	if got := m.Len(); got != 5 {
		t.Errorf("Len() = %d, want 5: every version is its own entry", got)
	}
}

func TestTombstoneFound(t *testing.T) {
	m := newTestMemtable(t, 0)

	key := []byte("the-key")
	mustPut(t, m, key, []byte("alive"), 1, KindValue)
	mustPut(t, m, key, nil, 2, KindTombstone)

	value, kind, found := m.Get(key)
	if !found {
		t.Fatal("Get: a tombstone must count as found, so the read path stops here")
	}
	if kind != KindTombstone {
		t.Errorf("kind = %v, want %v", kind, KindTombstone)
	}
	if value != nil {
		t.Errorf("value = %q, want nil", value)
	}

	// The older version is still there, for the flush to drop.
	if got := m.Len(); got != 2 {
		t.Errorf("Len() = %d, want 2", got)
	}

	// A newer value resurrects the key.
	mustPut(t, m, key, []byte("back"), 3, KindValue)
	value, kind, found = m.Get(key)
	if !found || kind != KindValue || !bytes.Equal(value, []byte("back")) {
		t.Errorf("Get after resurrect = (%q, %v, %v), want (\"back\", value, true)", value, kind, found)
	}
}

func TestIterateOrder(t *testing.T) {
	m := newTestMemtable(t, 0)

	const (
		nKeys    = 200
		versions = 3
	)

	seqNr := uint64(0)
	for v := range versions {
		for i := range nKeys {
			mustPut(t, m, testKey(i), testValue(v), seqNr, KindValue)
			seqNr++
		}
	}

	var (
		count   int
		prevKey []byte
		prevSeq uint64
	)
	for it := m.Iterator(); it.Valid(); it.Next() {
		key, seq := it.KeyRef(), it.SeqNr()

		if prevKey != nil {
			switch c := bytes.Compare(prevKey, key); {
			case c > 0:
				t.Fatalf("entry %d: user keys out of order: %x then %x", count, prevKey, key)
			case c == 0 && seq >= prevSeq:
				t.Fatalf("entry %d: key %x seqNr %d then %d, want descending",
					count, key, prevSeq, seq)
			}
		}

		prevKey, prevSeq = slices.Clone(key), seq
		count++
	}

	if want := nKeys * versions; count != want {
		t.Errorf("iterated %d entries, want %d", count, want)
	}
	if int64(count) != m.Len() {
		t.Errorf("iterated %d entries, Len() = %d", count, m.Len())
	}
}

// TestIterateNewestOnly is the pass the flush will run: one sorted sweep
// keeping the first occurrence of each user key.
func TestIterateNewestOnly(t *testing.T) {
	m := newTestMemtable(t, 0)

	const nKeys = 100

	seqNr := uint64(0)
	for v := range 4 {
		for i := range nKeys {
			mustPut(t, m, testKey(i), fmt.Appendf(nil, "v%d", v), seqNr, KindValue)
			seqNr++
		}
	}

	var (
		kept    int
		prevKey []byte
	)
	for it := m.Iterator(); it.Valid(); it.Next() {
		if prevKey != nil && bytes.Equal(prevKey, it.KeyRef()) {
			continue
		}
		if want := []byte("v3"); !bytes.Equal(it.ValueRef(), want) {
			t.Fatalf("key %x: first occurrence is %q, want the newest %q",
				it.KeyRef(), it.ValueRef(), want)
		}
		prevKey = slices.Clone(it.KeyRef())
		kept++
	}

	if kept != nKeys {
		t.Errorf("kept %d user keys, want %d", kept, nKeys)
	}
}

func TestSeek(t *testing.T) {
	m := newTestMemtable(t, 0)

	for _, k := range []string{"a", "c", "e"} {
		mustPut(t, m, []byte(k), []byte(k), 1, KindValue)
	}

	tests := []struct {
		seek string
		want string // "" means the cursor should be exhausted
	}{
		{"a", "a"},
		{"b", "c"},
		{"c", "c"},
		{"d", "e"},
		{"e", "e"},
		{"f", ""},
	}

	for _, tc := range tests {
		it := m.SeekToKey([]byte(tc.seek))
		if tc.want == "" {
			if it.Valid() {
				t.Errorf("SeekToKey(%q) landed on %q, want exhausted", tc.seek, it.KeyRef())
			}
			continue
		}
		if !it.Valid() {
			t.Errorf("SeekToKey(%q): exhausted, want %q", tc.seek, tc.want)
			continue
		}
		if got := string(it.KeyRef()); got != tc.want {
			t.Errorf("SeekToKey(%q) = %q, want %q", tc.seek, got, tc.want)
		}
	}
}

// TestSeekPicksVersion pins the (key, seqNr) ordering: seeking with a seqNr
// lands on the newest version that is no newer than it, which is what an
// MVCC snapshot read will need.
func TestSeekPicksVersion(t *testing.T) {
	m := newTestMemtable(t, 0)

	key := []byte("k")
	for _, seqNr := range []uint64{10, 20, 30} {
		mustPut(t, m, key, fmt.Appendf(nil, "v%d", seqNr), seqNr, KindValue)
	}

	for _, tc := range []struct {
		at   uint64
		want string
	}{
		{math.MaxUint64, "v30"},
		{30, "v30"},
		{29, "v20"},
		{20, "v20"},
		{11, "v10"},
		{10, "v10"},
	} {
		it := m.Seek(key, tc.at)
		if !it.Valid() {
			t.Errorf("Seek(k, %d): exhausted", tc.at)
			continue
		}
		if got := string(it.ValueRef()); got != tc.want {
			t.Errorf("Seek(k, %d) = %q, want %q", tc.at, got, tc.want)
		}
	}
}

// TestCallerBufferReuse is the contract that lets a caller hand Put a scratch
// buffer: the memtable copies both key and value.
func TestCallerBufferReuse(t *testing.T) {
	m := newTestMemtable(t, 0)

	key := make([]byte, 16)
	value := make([]byte, 32)

	const n = 100
	for i := range n {
		copy(key, testKey(i))
		copy(value, testValue(i))
		mustPut(t, m, key, value[:len(testValue(i))], uint64(i), KindValue)
	}

	// Scribble over the buffers the caller reused.
	for i := range key {
		key[i] = 0xFF
	}
	for i := range value {
		value[i] = 0xFF
	}

	for i := range n {
		got, _, found := m.Get(testKey(i))
		if !found {
			t.Fatalf("Get(key %d): not found — the key was not copied", i)
		}
		if want := testValue(i); !bytes.Equal(got, want) {
			t.Fatalf("Get(key %d) = %q, want %q — the value was not copied", i, got, want)
		}
	}
}

// TestBudgetCrossing: crossing MemoryBudget is a number Put hands back, not an
// error, and the memtable keeps working past it.
func TestBudgetCrossing(t *testing.T) {
	// Room for a handful of entries, no more.
	const budget = 1024
	m := newTestMemtable(t, budget)

	var (
		crossedAt = -1
		prev      int64
	)
	for i := range 200 {
		used, err := m.Put(testKey(i), testValue(i), uint64(i), KindValue)
		if err != nil {
			t.Fatalf("Put(key %d) past the budget: %v, want it to keep going", i, err)
		}
		// Batched per shard, so it can repeat or dip when the goroutine
		// moves shard — but never run ahead of what was handed out.
		if used > m.Size() {
			t.Fatalf("Put(key %d) reported %d bytes used, over the %d the arena has handed out",
				i, used, m.Size())
		}
		prev = used

		if crossedAt < 0 && used >= budget {
			crossedAt = i
		}
	}

	// It lags by at most one unflushed quantum per shard.
	if lag := m.Size() - prev; lag < 0 || lag > m.arena.usedSlack() {
		t.Errorf("the last Put reported %d bytes used, %d off the %d handed out: more than the %d of slack",
			prev, lag, m.Size(), m.arena.usedSlack())
	}

	if crossedAt < 0 {
		t.Fatalf("200 entries never crossed the budget of %d, last total %d", budget, prev)
	}
	if crossedAt == 0 {
		t.Fatal("the budget was crossed by the first entry: the test cannot tell before from after")
	}

	if got := m.Size(); got <= budget {
		t.Errorf("Size() = %d, want more than the budget of %d", got, budget)
	}
	if got, want := m.Len(), int64(200); got != want {
		t.Errorf("Len() = %d, want %d", got, want)
	}
	if got := m.Reserved(); got < m.Size() {
		t.Errorf("Reserved() = %d, under the %d bytes handed out", got, m.Size())
	}

	// Everything is still there on both sides of the crossing.
	for i := range 200 {
		if _, _, found := m.Get(testKey(i)); !found {
			t.Fatalf("Get(key %d): not found", i)
		}
	}

	var count int
	for it := m.Iterator(); it.Valid(); it.Next() {
		count++
	}
	if count != 200 {
		t.Errorf("iterated %d entries, want 200", count)
	}
}

// TestClose: the one thing that gives the C memory back.
func TestClose(t *testing.T) {
	m, err := New(DefaultConfig())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for i := range 100 {
		mustPut(t, m, testKey(i), testValue(i), uint64(i), KindValue)
	}
	if m.Reserved() == 0 {
		t.Fatal("Reserved() = 0 after 100 puts, want the chunks the arena took")
	}

	m.Close()

	if got := m.Reserved(); got != 0 {
		t.Errorf("Reserved() = %d after Close, want 0: the arena was not freed", got)
	}
	if m.Size() == 0 {
		t.Error("Size() = 0 after Close, want what was handed out")
	}
	if _, err := m.Put([]byte("k"), []byte("v"), 1000, KindValue); !errors.Is(err, ErrClosed) {
		t.Errorf("Put after Close = %v, want ErrClosed", err)
	}

	m.Close()
	if got := m.Reserved(); got != 0 {
		t.Errorf("Reserved() = %d after a second Close, want 0", got)
	}
}

func TestDuplicateSeqNr(t *testing.T) {
	m := newTestMemtable(t, 0)

	key := []byte("the-key")
	mustPut(t, m, key, []byte("first"), 1, KindValue)

	sizeBefore, lenBefore := m.Size(), m.Len()

	rejected := []byte("second")
	if _, err := m.Put(key, rejected, 1, KindValue); !errors.Is(err, ErrDuplicateSeqNr) {
		t.Fatalf("Put with a reused seqNr returned %v, want ErrDuplicateSeqNr", err)
	}

	if got := m.Len(); got != lenBefore {
		t.Errorf("Len() = %d after a rejected Put, want %d", got, lenBefore)
	}

	// The list finds the duplicate before it builds anything, so a
	// rejected Put costs the arena nothing.
	if got := m.Size(); got != sizeBefore {
		t.Errorf("Size() = %d after a rejected Put, want %d: it allocated for an entry it did not store",
			got, sizeBefore)
	}

	// The rejected write left the older version alone.
	if v, _, _ := m.Get(key); !bytes.Equal(v, []byte("first")) {
		t.Errorf("Get after a rejected Put = %q, want %q", v, "first")
	}

	// The same key at another seqNr is a different entry, and fine.
	mustPut(t, m, key, []byte("second"), 2, KindValue)

	// A different key at the same seqNr is a different entry too.
	mustPut(t, m, []byte("other-key"), []byte("x"), 1, KindValue)
}

func TestInvalidKeyLen(t *testing.T) {
	m := newTestMemtable(t, 0)

	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"too long", bytes.Repeat([]byte("k"), keys.MaxKeyLen+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := m.Put(tc.key, []byte("v"), 1, KindValue); !errors.Is(err, keys.ErrInvalidKeyLen) {
				t.Errorf("Put = %v, want keys.ErrInvalidKeyLen", err)
			}
		})
	}

	// The bounds themselves are fine.
	mustPut(t, m, bytes.Repeat([]byte("k"), keys.MinKeyLen), []byte("v"), 1, KindValue)
	mustPut(t, m, bytes.Repeat([]byte("k"), keys.MaxKeyLen), []byte("v"), 2, KindValue)
}

func TestInvalidKind(t *testing.T) {
	m := newTestMemtable(t, 0)

	for _, kind := range []Kind{0, 3, 255} {
		if _, err := m.Put([]byte("k"), []byte("v"), 1, kind); !errors.Is(err, ErrInvalidKind) {
			t.Errorf("Put with kind %d = %v, want ErrInvalidKind", kind, err)
		}
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
		want error
	}{
		{"zero budget", Config{MemoryBudget: 0, P: 0.5}, ErrInvalidMemoryBudget},
		{"negative budget", Config{MemoryBudget: -1, P: 0.5}, ErrInvalidMemoryBudget},
		{"zero p", Config{MemoryBudget: 1 << 20, P: 0}, ErrInvalidP},
		{"p above one", Config{MemoryBudget: 1 << 20, P: 1.5}, ErrInvalidP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.cfg); !errors.Is(err, tc.want) {
				t.Errorf("New = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestSizeAccounting brackets what an entry costs. It is a range rather than a
// number because the list allocates the node, and a node carries a tower of a
// random height: the floor is the payload with a one-level node around it, the
// ceiling is cslbench.EntrySize, which assumes the tallest tower there is.
func TestSizeAccounting(t *testing.T) {
	m := newTestMemtable(t, 0)

	var (
		floor   int64
		ceiling int64
	)
	charge := func(keyLen, valueLen int) {
		floor += int64(align8(oneLevelNodeSize+keyLen) + align8(valueLen+entryOverhead))
		ceiling += int64(cslbench.EntrySize(keyLen, valueLen))
	}

	for i := range 100 {
		key, value := testKey(i), testValue(i)
		mustPut(t, m, key, value, uint64(i), KindValue)
		charge(len(key), len(value))
	}

	// A tombstone is charged for its key and the tag byte alone.
	key := testKey(1000)
	mustPut(t, m, key, nil, 1000, KindTombstone)
	charge(len(key), 0)

	if got := m.Size(); got < floor || got > ceiling {
		t.Errorf("Size() = %d, want between %d and %d", got, floor, ceiling)
	}
}

// oneLevelNodeSize is a node header plus a single next pointer: what an entry
// costs before its tower grows.
const oneLevelNodeSize = 48

func align8(n int) int { return (n + 7) &^ 7 }

// TestConcurrentPutThenIterate is the reason this package is worth running
// under -race: concurrent writers on one memtable, then one ordered sweep.
func TestConcurrentPutThenIterate(t *testing.T) {
	m := newTestMemtable(t, 16<<20)

	const n = 100_000

	numThreads := runtime.GOMAXPROCS(0)

	var wg sync.WaitGroup
	for start := range numThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Strided, so the threads interleave across the key space
			// instead of each owning a contiguous run.
			for i := start; i < n; i += numThreads {
				if _, err := m.Put(testKey(i), testValue(i), uint64(i), KindValue); err != nil {
					t.Errorf("Put(key %d): %v", i, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	if got := m.Len(); got != n {
		t.Fatalf("Len() = %d, want %d", got, n)
	}

	var (
		count   int
		prevKey []byte
	)
	for it := m.Iterator(); it.Valid(); it.Next() {
		if prevKey != nil && bytes.Compare(prevKey, it.KeyRef()) >= 0 {
			t.Fatalf("entry %d: keys out of order after concurrent Puts", count)
		}
		prevKey = slices.Clone(it.KeyRef())
		count++
	}

	if count != n {
		t.Errorf("iterated %d entries, want %d", count, n)
	}

	for i := range n {
		if _, _, found := m.Get(testKey(i)); !found {
			t.Fatalf("Get(key %d): not found", i)
		}
	}
}

// TestConcurrentGetDuringPut checks a reader never observes a half-built
// entry while writers are running.
func TestConcurrentGetDuringPut(t *testing.T) {
	m := newTestMemtable(t, 16<<20)

	const n = 50_000

	numThreads := runtime.GOMAXPROCS(0)

	var wg sync.WaitGroup
	for start := range numThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := start; i < n; i += numThreads {
				if _, err := m.Put(testKey(i), testValue(i), uint64(i), KindValue); err != nil {
					t.Errorf("Put(key %d): %v", i, err)
					return
				}
			}
		}()
	}

	for range numThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range n {
				value, kind, found := m.Get(testKey(i))
				if !found {
					continue // not written yet
				}
				if kind != KindValue || !bytes.Equal(value, testValue(i)) {
					t.Errorf("Get(key %d) = (%q, %v), want (%q, value)",
						i, value, kind, testValue(i))
					return
				}
			}
		}()
	}

	wg.Wait()
}
