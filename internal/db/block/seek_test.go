package block

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
)

func TestSeekGE(t *testing.T) {
	for _, group := range []int{1, 4, 16} {
		cfg := BlockCfg{BlockSize: 4096, RestartGroupSize: group}
		for _, n := range []int{0, 1, 8, 11} {
			for _, e := range []*BlockEncoder{NewEncoder(cfg), NewIndexEncoder(cfg)} {
				t.Run(fmt.Sprintf("group=%d/count=%d/type=%d", group, n, e.blockType), func(t *testing.T) {
					checkSeekGE(t, e, n)
				})
			}
		}
	}
}

func checkSeekGE(t *testing.T, e *BlockEncoder, n int) {
	t.Helper()
	keys, values := make([][]byte, n), make([][]byte, n)
	for i := range keys {
		keys[i] = []byte{'k', byte(2*i + 1)}
		if e.blockType == BlockTypeData && i%3 != 0 {
			values[i] = []byte{byte(i)}
		}
		if err := e.Push(keys[i], values[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Commit(); err != nil {
		t.Fatal(err)
	}

	d := NewBlockDecoder(e.cfg, e.Bytes())
	for i := range 2*n + 1 {
		target := []byte{'k', byte(i)}
		want, exact := slices.BinarySearchFunc(keys, target, bytes.Compare)
		it, ordinal, found, err := d.SeekGE(target)
		if err != nil || ordinal != want || found != (want < n) || (it != nil) != found {
			t.Fatalf("SeekGE(%x) = (%p, %d, %v, %v), want ordinal %d, found %v", target, it, ordinal, found, err, want, want < n)
		}
		for j := want; j < n; j++ {
			if !bytes.Equal(it.KeyRef(), keys[j]) || !bytes.Equal(it.ValueRef(), values[j]) {
				t.Fatalf("SeekGE(%x) at %d: got (%x, %x), want (%x, %x)", target, j, it.KeyRef(), it.ValueRef(), keys[j], values[j])
			}
			err := it.Forward()
			if j+1 < n && err != nil || j+1 == n && !errors.Is(err, io.EOF) {
				t.Fatalf("Forward after %d: %v", j, err)
			}
		}
		v, err := d.Find(target)
		if err != nil || (v != nil) != exact || exact && !bytes.Equal(v, values[want]) {
			t.Fatalf("Find(%x) = (%#v, %v), want exact match %v", target, v, err, exact)
		}
	}
}

func TestSeekGEChecksChecksum(t *testing.T) {
	cfg := DefaultBlockCfg()
	buf := encodeBlock(t, cfg, [][]byte{[]byte("a")}, [][]byte{nil})
	buf[0] ^= 1
	if _, _, found, err := NewBlockDecoder(cfg, buf).SeekGE(nil); found || !errors.Is(err, ErrChecksumInvalid) {
		t.Fatalf("SeekGE on corrupt block: found %v, error %v", found, err)
	}
}
