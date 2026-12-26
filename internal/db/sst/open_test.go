package sst

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"hedgedb/go/internal/db/block"
)

func TestOpen(t *testing.T) {
	path, built, keys := buildTestTable(t)
	reopened, err := Open(path, Config{Block: block.DefaultBlockCfg()})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Release()
	if !reflect.DeepEqual(reopened.footer, built.footer) || !reflect.DeepEqual(reopened.index, built.index) {
		t.Fatal("footer or resident index changed on reopen")
	}

	var cursor block.IndexCursor
	for _, key := range append(keys, "", "a", "b", "c", "e", "f", "g", "p", "z", "zoo\x00") {
		want, found := built.index.findBlockID(&cursor, []byte(key))
		if got, ok := reopened.index.findBlockID(&cursor, []byte(key)); got != want || ok != found {
			t.Errorf("%q: got (%d, %v), want (%d, %v)", key, got, ok, want, found)
		}
	}

	idx := reopened.index
	meta := make([]metaIndexEntry, len(idx.meta))
	packed := make([]byte, len(idx.keys))
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := openIndex(idx.cfg, idx.blocks, meta, packed); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("rebuilding the meta-index allocated %v times with supplied storage", allocs)
	}
}

func TestOpenCorruption(t *testing.T) {
	path, table, _ := buildTestTable(t)
	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	badPath := filepath.Join(t.TempDir(), "bad.sst")
	if got, err := Open(badPath, Config{}); got != nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: got %v, %v", got, err)
	}

	check := func(name string, buf []byte, want error) {
		t.Helper()
		if err := os.WriteFile(badPath, buf, 0o644); err != nil {
			t.Fatal(err)
		}
		got, err := Open(badPath, Config{})
		if got != nil {
			got.Release()
			t.Fatalf("accepted %s", name)
		}
		if err == nil || want != nil && !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", name, err, want)
		}
	}
	f := table.footer
	end := len(src) - footerSize
	check("short file", src[:footerSize-1], io.ErrUnexpectedEOF)
	check("truncated footer", src[:len(src)-1], block.ErrChecksumInvalid)
	check("truncated index", slices.Concat(src[:end-1], src[end:]), nil)
	buf := slices.Clone(src)
	buf[end-1] ^= 1
	check("last index checksum", buf, block.ErrChecksumInvalid)
	buf[end-1] ^= 1
	copy(buf[f.indexOffset:], src[:f.cfg.BlockSize])
	check("data block in index", buf, block.ErrInvalidTrailer)

	enc := block.NewIndexEncoder(f.cfg)
	if err := enc.Push([]byte("e"), nil); err != nil {
		t.Fatal(err)
	}
	if err := enc.Commit(); err != nil {
		t.Fatal(err)
	}
	copy(buf[f.indexOffset:], enc.Bytes())
	check("too few separators", buf, nil)

	for _, tc := range []struct {
		name string
		edit func(*footer)
	}{
		{"wrong packed key count", func(f *footer) { f.metaIndexKeyBytes++ }},
		{"smallest above first separator", func(f *footer) { f.smallest = []byte("bat") }},
		{"wrong final separator", func(f *footer) { f.largest = []byte("zzz") }},
	} {
		bad := f
		tc.edit(&bad)
		footerBytes, err := encodeFooter(bad, int64(len(src)))
		if err != nil {
			t.Fatal(err)
		}
		check(tc.name, slices.Concat(src[:end], footerBytes), nil)
	}
}

func TestReadFullAt(t *testing.T) {
	src := bytes.NewReader([]byte("abc"))
	buf := make([]byte, 2)
	if err := readFullAt(src, buf, 1); err != nil || string(buf) != "bc" {
		t.Fatalf("got %q, %v", buf, err)
	}
	if err := readFullAt(src, buf, 2); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short read: %v", err)
	}
}
