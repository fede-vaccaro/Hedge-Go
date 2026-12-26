package qf

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/cespare/xxhash"
)

func newTestBuilder(t *testing.T, keys int) (*Builder, []byte) {
	t.Helper()
	n, err := Size(uint64(keys))
	if err != nil {
		t.Fatal(err)
	}
	buf := bytes.Repeat([]byte{0xff}, n)
	b, err := NewBuilder(buf)
	if err != nil {
		t.Fatal(err)
	}
	return b, buf
}

func TestDisabled(t *testing.T) {
	b, buf := newTestBuilder(t, 0)
	if len(buf) != 0 {
		t.Fatal(len(buf))
	}
	if err := b.Add(42); err != nil {
		t.Fatal(err)
	}
	f, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	g, err := Open(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, filter := range []Filter{{}, f, g} {
		if filter.Enabled() || !filter.MayContain(42) || !filter.MayContain(0) {
			t.Fatal("disabled filter rejected a candidate")
		}
	}
}

func TestPackedSize(t *testing.T) {
	for keys, want := range map[uint64]int{0: 0, 1: 21, 6: 21, 7: 34, 12: 34, 13: 60, 1_000_000: 3_407_880} {
		if n, err := Size(keys); err != nil || n != want {
			t.Fatalf("Size(%d) = %d, %v, want %d", keys, n, err, want)
		}
	}
	if _, err := Size(math.MaxUint64); !errors.Is(err, ErrSize) {
		t.Fatal(err)
	}
}

func TestQF01(t *testing.T) {
	want, err := hex.DecodeString("5146303100208800808cf62d39527ecce6348c5ef6")
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"a", "b", "hello", "x", "foo", "z"}
	b, buf := newTestBuilder(t, len(keys))
	f, err := Open(want)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		h := Hash([]byte(k))
		if !f.MayContain(h) {
			t.Fatalf("missed %q", k)
		}
		if err := b.Add(h); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Finish(); err != nil || !bytes.Equal(buf, want) {
		t.Fatalf("encoded %x, error %v", buf, err)
	}
}

func TestRuns(t *testing.T) {
	const home = 7 << remainderBits
	for _, input := range [][]uint64{
		{1, 1<<remainderBits | 2, 2},
		{home + 7, home + 5, home + 6, 3, 2, 1},
		{home + 1023, home, home + 1, home + 999, home + 812, home + 8},
		{0, 1, 2, 1 << remainderBits, 3, 2 << remainderBits},
	} {
		b, buf := newTestBuilder(t, len(input))
		for _, h := range input {
			if err := b.Add(h); err != nil {
				t.Fatal(err)
			}
			if err := b.Add(h | 1<<40); err != nil {
				t.Fatal(err)
			}
		}
		f, err := b.Finish()
		if err != nil {
			t.Fatal(err)
		}
		if !errors.Is(b.Add(0), ErrFinished) {
			t.Fatal("write after finish")
		}
		g, err := Open(slices.Clone(buf))
		if err != nil {
			t.Fatal(err)
		}
		for h := uint64(0); h < 8<<remainderBits; h++ {
			want := slices.Contains(input, h)
			if f.MayContain(h) != want || g.MayContain(h) != want {
				t.Fatalf("hash %d, input %v, want %v", h, input, want)
			}
		}
	}
}

func TestCapacityFailure(t *testing.T) {
	b, _ := newTestBuilder(t, 6)
	for i := range 6 {
		if err := b.Add(uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Add(6); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	if f, err := b.Finish(); !errors.Is(err, ErrFull) || f.Enabled() {
		t.Fatal("partial filter published")
	}
}

func TestInvalidSection(t *testing.T) {
	b, buf := newTestBuilder(t, 6)
	if err := b.Add(1234); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Finish(); err != nil {
		t.Fatal(err)
	}
	for i := range buf {
		buf[i] ^= 1
		if _, err := Open(buf); err == nil {
			t.Fatalf("corrupt byte %d", i)
		}
		buf[i] ^= 1
		if i > 0 {
			if _, err := Open(buf[:i]); err == nil {
				t.Fatalf("truncated at %d", i)
			}
		}
	}
	end := len(buf) - checksumSize
	for _, bad := range []byte{0xff, continuation, shifted, occupied | shifted} {
		clear(buf[len(magic):])
		buf[len(magic)] = bad
		binary.BigEndian.PutUint32(buf[end:], uint32(xxhash.Sum64(buf[:end])))
		if _, err := Open(buf); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("accepted malformed runs %x", bad)
		}
	}
}

func TestConcurrentReopen(t *testing.T) {
	const n = 3 * 16384
	b, buf := newTestBuilder(t, n)
	r := rand.New(rand.NewPCG(123, 456))
	hashes := make([]uint64, n)
	want := make(map[uint64]bool)
	mask := (b.filter.mask+1)<<remainderBits - 1
	for i := range hashes {
		var key [16]byte
		binary.LittleEndian.PutUint64(key[:], r.Uint64())
		binary.LittleEndian.PutUint64(key[8:], r.Uint64())
		h := Hash(key[:])
		if err := b.Add(h); err != nil {
			t.Fatal(err)
		}
		hashes[i] = h
		want[h&mask] = true
	}
	if _, err := b.Finish(); err != nil {
		t.Fatal(err)
	}
	f, err := Open(slices.Clone(buf))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := w; i < n; i += 8 {
				h := hashes[i]
				if !f.MayContain(h) || f.MayContain(^h) != want[(^h)&mask] {
					t.Errorf("incorrect query at %d", i)
					return
				}
			}
		})
	}
	wg.Wait()
	if allocs := testing.AllocsPerRun(1000, func() { f.MayContain(hashes[0]) }); allocs != 0 {
		t.Fatal(allocs)
	}
}
