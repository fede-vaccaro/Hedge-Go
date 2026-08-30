package cslbench

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"
)

// kindTest stands in for the memtable's value-type tag, which the list only
// stores.
const kindTest = byte(1)

func newTestList() *ConcurrentSkiplist { return NewConcurrentSkipList(0.5, &testAllocator{}) }

type entry struct {
	key   string
	seq   uint64
	value string
}

func collect(s *ConcurrentSkiplist) []entry {
	var got []entry
	for it := s.First(); it.Valid(); it.Next() {
		got = append(got, entry{key: string(it.Key()), seq: it.Seq(), value: string(it.Value())})
	}
	return got
}

func TestAddAndSeek(t *testing.T) {
	s := newTestList()

	if !s.Add([]byte("b"), 2, kindTest, []byte("b2")) {
		t.Fatal("Add: reported a duplicate on an empty list")
	}
	if !s.Add([]byte("a"), 1, kindTest, []byte("a1")) {
		t.Fatal("Add: reported a duplicate")
	}
	if s.Add([]byte("a"), 1, kindTest, []byte("again")) {
		t.Error("Add of the same (key, seq) reported true, want false")
	}

	tag, v, ok := s.Get([]byte("a"), 1)
	if !ok || string(v) != "a1" || tag != kindTest {
		t.Errorf("Get(a, 1) = %d, %q, %v", tag, v, ok)
	}
	if _, _, ok := s.Get([]byte("a"), 2); ok {
		t.Error("Get(a, 2) found something, want nothing")
	}

	it := s.SeekGE([]byte("a"), math.MaxUint64)
	if !it.Valid() || string(it.Key()) != "a" || it.Seq() != 1 {
		t.Errorf("SeekGE(a, max) landed on %q@%d", it.Key(), it.Seq())
	}

	it = s.SeekGE([]byte("c"), math.MaxUint64)
	if it.Valid() {
		t.Errorf("SeekGE(c, max) landed on %q, want the end", it.Key())
	}
}

// TestVersionOrder pins memtable_cmp: user keys ascending, versions of one key
// newest first. The prefix cases are the ones a "user key || ^seq" byte
// encoding would get wrong — "a" has to sort before every key it prefixes, no
// matter what its seqNr is.
func TestVersionOrder(t *testing.T) {
	in := []entry{
		{"a\x01", 9, "a1-9"},
		{"a", 1, "a-1"},
		{"a", 7, "a-7"},
		{"a\x00b", 3, "a0b-3"},
		{"a", 300, "a-300"},
		{"b", 2, "b-2"},
	}

	s := newTestList()
	for _, e := range in {
		if !s.Add([]byte(e.key), e.seq, kindTest, []byte(e.value)) {
			t.Fatalf("Add(%q, %d): duplicate", e.key, e.seq)
		}
	}

	want := []entry{
		{"a", 300, "a-300"},
		{"a", 7, "a-7"},
		{"a", 1, "a-1"},
		{"a\x00b", 3, "a0b-3"},
		{"a\x01", 9, "a1-9"},
		{"b", 2, "b-2"},
	}
	if got := collect(s); !slices.Equal(got, want) {
		t.Errorf("iteration gave\n%v\nwant\n%v", got, want)
	}

	// The newest version of a key is what a seek to MaxUint64 lands on.
	for _, tc := range []struct{ key, value string }{
		{"a", "a-300"},
		{"a\x00b", "a0b-3"},
		{"a\x01", "a1-9"},
	} {
		it := s.SeekGE([]byte(tc.key), math.MaxUint64)
		if !it.Valid() || string(it.Key()) != tc.key || string(it.Value()) != tc.value {
			t.Errorf("SeekGE(%q, max) = %q@%d %q, want %q", tc.key, it.Key(), it.Seq(), it.Value(), tc.value)
		}
	}
}

func TestRemove(t *testing.T) {
	s := newTestList()
	s.Add([]byte("a"), 1, kindTest, []byte("a1"))
	s.Add([]byte("b"), 1, kindTest, []byte("b1"))

	if !s.Remove([]byte("a"), 1) {
		t.Error("Remove(a, 1) = false, want true")
	}
	if s.Remove([]byte("a"), 1) {
		t.Error("Remove of an already removed entry = true, want false")
	}
	if _, _, ok := s.Get([]byte("a"), 1); ok {
		t.Error("Get after Remove found the entry")
	}
	if got, want := collect(s), []entry{{"b", 1, "b1"}}; !slices.Equal(got, want) {
		t.Errorf("iteration gave %v, want %v", got, want)
	}
}

func TestEmptyValue(t *testing.T) {
	s := newTestList()
	s.Add([]byte("tombstone"), 4, kindTest, nil)

	_, v, ok := s.Get([]byte("tombstone"), 4)
	if !ok {
		t.Fatal("Get: not found")
	}
	if len(v) != 0 {
		t.Errorf("Get = %q, want empty", v)
	}
}

func testKey(i int) []byte {
	k := make([]byte, 16)
	binary.BigEndian.PutUint64(k, uint64(i)*0x9E3779B97F4A7C15)
	binary.BigEndian.PutUint64(k[8:], uint64(i))
	return k
}

// TestConcurrentAddSurvivesGC is the check on node.go's reachability argument:
// nodes live in memory the collector does not scan, so if anything but the
// allocator were holding them up, dropping the caller's buffers and forcing a
// few collections would lose them.
func TestConcurrentAddSurvivesGC(t *testing.T) {
	const perThread = 5000

	numThreads := runtime.GOMAXPROCS(0)
	s := newTestList()

	var wg sync.WaitGroup
	for id := range numThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perThread {
				n := id*perThread + i
				value := []byte(fmt.Sprintf("value-%d", n))
				if !s.Add(testKey(n), uint64(n+1), kindTest, value) {
					t.Errorf("Add(%d): duplicate", n)
					return
				}
			}
		}()
	}
	wg.Wait()

	for range 3 {
		runtime.GC()
	}

	total := numThreads * perThread
	for n := range total {
		_, v, ok := s.Get(testKey(n), uint64(n+1))
		if !ok {
			t.Fatalf("Get(%d): not found", n)
		}
		if want := fmt.Sprintf("value-%d", n); string(v) != want {
			t.Fatalf("Get(%d) = %q, want %q", n, v, want)
		}
	}

	var (
		count int
		prev  []byte
	)
	for it := s.First(); it.Valid(); it.Next() {
		if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
			t.Fatalf("iteration went backwards at %x", it.Key())
		}
		prev = bytes.Clone(it.Key())
		count++
	}
	if count != total {
		t.Errorf("iterated %d entries, want %d", count, total)
	}
}
