package sst

import (
	"bytes"
	"errors"
	"slices"
	"sync"
	"testing"

	"hedgedb/go/internal/db/block"
)

func TestFindBlockID(t *testing.T) {
	cfg := block.BlockCfg{BlockSize: 24, RestartGroupSize: 2}
	data := [][]string{
		{"a", "aa", "ab"}, {"abc", "az"}, {"c", "cougar"},
		{"dog", "doghouse"}, {"doghouse1", "doghouse2"}, {"doghouse3", "eel"},
		{"f", "fox"}, {"owl", "ox"}, {"oxen", "pear"}, {"zoo", "zz"},
	}
	separators := []string{"ab", "b", "d", "doghouse", "doghouse2", "ef", "g", "ox", "q", "zz"}
	b := newIndexBuilder(cfg)
	for i, keys := range data {
		last := []byte(keys[len(keys)-1])
		if i+1 == len(data) {
			if err := b.finish(last); err != nil {
				t.Fatal(err)
			}
		} else if err := b.add(last, []byte(data[i+1][0])); err != nil {
			t.Fatal(err)
		}
	}

	meta := make([]metaIndexEntry, len(b.blocks)/cfg.BlockSize)
	packed := make([]byte, b.metaIndexKeyBytes)
	idx, err := openIndex(cfg, b.blocks, meta, packed)
	if err != nil {
		t.Fatal(err)
	}
	bases := make([]int, len(meta))
	for i, entry := range meta {
		bases[i] = entry.base
	}
	if idx.dataBlocks != len(data) || !slices.Equal(bases, []int{0, 3, 5, 8}) {
		t.Fatalf("got %d data blocks and base ordinals %v", idx.dataBlocks, bases)
	}

	var cursor block.IndexCursor
	for i, keys := range data {
		for _, k := range keys {
			if got, ok := idx.findBlockID(&cursor, []byte(k)); !ok || got != i {
				t.Errorf("stored key %q: got (%d,%v), want block %d", k, got, ok, i)
			}
		}
	}
	for _, sep := range separators {
		for _, k := range []string{"", sep[:len(sep)-1], sep, sep + "\x00", sep + "\xff"} {
			want, _ := slices.BinarySearch(separators, k)
			if got, ok := idx.findBlockID(&cursor, []byte(k)); got != want || ok != (want < len(data)) {
				t.Errorf("target %q: got (%d,%v), want (%d,%v)", k, got, ok, want, want < len(data))
			}
		}
	}

	if allocs := testing.AllocsPerRun(1000, func() {
		idx.findBlockID(&cursor, []byte("az"))
		idx.findBlockID(&cursor, []byte("g"))
	}); allocs != 0 {
		t.Fatalf("allocations per lookup pair: %v", allocs)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var c block.IndexCursor
			for range 100 {
				for i, sep := range separators {
					if got, ok := idx.findBlockID(&c, []byte(sep)); !ok || got != i {
						t.Errorf("separator %q: got (%d,%v), want block %d", sep, got, ok, i)
						return
					}
				}
			}
		})
	}
	wg.Wait()
}

func TestOpenIndex(t *testing.T) {
	cfg := block.DefaultBlockCfg()
	encode := func(keys ...string) []byte {
		t.Helper()
		e := block.NewIndexEncoder(cfg)
		for _, key := range keys {
			if err := e.Push([]byte(key), nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := e.Commit(); err != nil {
			t.Fatal(err)
		}
		return e.Bytes()
	}

	first := encode("a", "c")
	last := bytes.Repeat([]byte{0xff}, block.MaxKeyLen)
	buf := slices.Concat(first, encode("d", string(last)))
	keys := make([]byte, 1+len(last))
	meta := make([]metaIndexEntry, 2)
	idx, err := openIndex(cfg, buf, meta, keys)
	if err != nil {
		t.Fatal(err)
	}
	if &idx.blocks[0] != &buf[0] || &idx.meta[0] != &meta[0] || &idx.keys[0] != &keys[0] {
		t.Fatal("index did not retain the supplied storage")
	}
	if !bytes.Equal(keys, slices.Concat([]byte("c"), last)) || meta[1].base != 2 {
		t.Fatalf("unexpected packed keys %x or meta-index %+v", keys, meta)
	}
	var cursor block.IndexCursor
	if got, ok := idx.findBlockID(&cursor, last); !ok || got != 3 {
		t.Fatalf("maximum length key: got (%d,%v), want block 3", got, ok)
	}

	for _, tc := range []struct {
		name              string
		blocks            []byte
		entries, keyBytes int
	}{
		{"empty index", nil, 0, 0},
		{"empty block", slices.Concat(first, encode()), 2, 1},
		{"duplicate boundary", slices.Concat(first, encode("c", "e")), 2, 2},
		{"descending boundary", slices.Concat(first, encode("b", "e")), 2, 2},
		{"truncated block", buf[:len(buf)-1], 2, len(keys)},
		{"too few entries", buf, 1, len(keys)},
		{"too many entries", buf, 3, len(keys)},
		{"short keys", buf, 2, len(keys) - 1},
		{"excess keys", buf, 2, len(keys) + 1},
	} {
		if _, err := openIndex(cfg, tc.blocks, make([]metaIndexEntry, tc.entries), make([]byte, tc.keyBytes)); err == nil {
			t.Errorf("accepted %s", tc.name)
		}
	}

	corrupt := slices.Clone(buf)
	corrupt[len(corrupt)-1] ^= 1
	if _, err := openIndex(cfg, corrupt, meta, keys); !errors.Is(err, block.ErrChecksumInvalid) {
		t.Errorf("second block checksum: %v", err)
	}
}
