package sst

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	"hedgedb/go/internal/db/block"
)

func TestSeparator(t *testing.T) {
	prefix := strings.Repeat("x", block.MaxKeyLen-2)
	var buf [block.MaxKeyLen]byte
	for _, tc := range []struct{ last, next, want string }{
		{"fox", "owl", "g"},
		{"fox", "fox\x00", "fox"},
		{"fox", "foy", "fox"},
		{"fox", "g", "fp"},
		{"fox", "ga", "g"},
		{"\x12\x34\xff\x78\x90", "\x12\x35", "\x12\x34\xff\x79"},
		{"a\xff\xff\x00\xff", "b", "a\xff\xff\x01"},
		{"a\xff\xff\x00", "b", "a\xff\xff\x00"},
		{"\xfe\xff", "\xff", "\xfe\xff"},
		{prefix + "ax", prefix + "bx", prefix + "b"},
	} {
		last, next := []byte(tc.last), []byte(tc.next)
		got := separator(buf[:0], last, next)
		if string(got) != tc.want || bytes.Compare(got, last) < 0 || bytes.Compare(got, next) >= 0 {
			t.Errorf("separator(%x, %x) = %x, want %x", tc.last, tc.next, got, tc.want)
		}
		if string(last) != tc.last || string(next) != tc.next {
			t.Fatal("separator modified a boundary key")
		}
	}
}

func TestIndexBuilder(t *testing.T) {
	cfg := block.BlockCfg{BlockSize: 22, RestartGroupSize: 2}
	b := newIndexBuilder(cfg)
	for _, pair := range []struct{ last, next string }{
		{"aa", "aaa"}, {"ab", "ac"}, {"az", "c"},
		{"cougar", "dog"}, {"dog", "eel"}, {"fa", "fau"},
	} {
		if err := b.add([]byte(pair.last), []byte(pair.next)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.finish([]byte("fox")); err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"aa", "ab", "b"}, {"d", "e", "fa"}, {"fox"}}
	if len(b.blocks) != len(want)*cfg.BlockSize {
		t.Fatalf("got %d index bytes, want %d", len(b.blocks), len(want)*cfg.BlockSize)
	}
	var cursor block.IndexCursor
	metaIndexKeyBytes := 0
	for i, keys := range want {
		buf := b.blocks[i*cfg.BlockSize : (i+1)*cfg.BlockSize]
		_, last, _, err := cursor.Validate(cfg, buf)
		if err != nil {
			t.Fatal(err)
		}
		metaIndexKeyBytes += len(last)
		d := block.NewBlockDecoder(cfg, buf)
		all, err := d.All()
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for k, v := range all {
			if len(v) != 0 {
				t.Fatalf("unexpected index value %x", v)
			}
			got = append(got, string(k))
		}
		if d.Err() != nil || !slices.Equal(got, keys) {
			t.Fatalf("block %d: got %q, %v, want %q", i, got, d.Err(), keys)
		}
	}
	if b.metaIndexKeyBytes != metaIndexKeyBytes {
		t.Fatalf("got %d meta-index key bytes, want %d", b.metaIndexKeyBytes, metaIndexKeyBytes)
	}
}

func TestIndexBuilderOversizedKey(t *testing.T) {
	b := newIndexBuilder(block.BlockCfg{BlockSize: 16, RestartGroupSize: 2})
	if err := b.finish([]byte("long")); !errors.Is(err, block.ErrBufferFull) {
		t.Fatalf("oversized final key: %v", err)
	}
	if len(b.blocks) != 0 || b.metaIndexKeyBytes != 0 {
		t.Fatal("emitted an empty index block")
	}
}
