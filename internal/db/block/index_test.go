package block

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/cespare/xxhash"
)

func TestIndexBlockExactFill(t *testing.T) {
	cfg := BlockCfg{BlockSize: 22, RestartGroupSize: 2}
	e := NewIndexEncoder(cfg)
	keys := [][]byte{[]byte("aa"), []byte("ab"), []byte("b")}
	for _, k := range keys {
		if err := e.Push(k, nil); err != nil {
			t.Fatal(err)
		}
	}
	want := []byte{2, 'a', 'a', 1, 1, 'b', 1, 'b'}
	if !bytes.Equal(e.Bytes(), want) {
		t.Fatalf("entry bytes %x, want %x", e.Bytes(), want)
	}
	if err := e.Push([]byte("c"), nil); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("overflow: %v", err)
	}
	buf := e.Bytes()
	if got := binary.BigEndian.Uint16(buf[len(buf)-SizeOfChecksum-SizeOfUint16:]); got != 1 {
		t.Fatalf("index block type %d", got)
	}
	d := NewBlockDecoder(cfg, buf)
	got, values := collectAll(t, d)
	if !slices.EqualFunc(got, keys, bytes.Equal) {
		t.Fatalf("decoded keys %q, want %q", got, keys)
	}
	for i, k := range keys {
		if len(values[i]) != 0 {
			t.Fatalf("unexpected value %q", values[i])
		}
		if v, err := d.Find(k); err != nil || v == nil || len(v) != 0 {
			t.Fatalf("Find(%q) = %#v, %v", k, v, err)
		}
	}
	if v, err := d.Find([]byte("ac")); err != nil || v != nil {
		t.Fatalf("missing key: %#v, %v", v, err)
	}
}

func TestIndexBlockReset(t *testing.T) {
	cfg := DefaultBlockCfg()
	key := []byte("key")
	data := encodeBlock(t, cfg, [][]byte{key}, [][]byte{[]byte("payload")})
	d := NewBlockDecoder(cfg, data)
	e := NewIndexEncoder(cfg)
	for range 2 {
		if v, err := d.Find(key); err != nil || string(v) != "payload" {
			t.Fatalf("data: %q, %v", v, err)
		}
		if err := e.Push(key, []byte("value")); !errors.Is(err, ErrIndexValue) {
			t.Fatalf("non-empty index value: %v", err)
		}
		if err := e.Push(key, []byte{}); err != nil {
			t.Fatal(err)
		}
		if err := e.Commit(); err != nil {
			t.Fatal(err)
		}
		d.Reset(e.Bytes())
		if n, err := d.KvCount(); err != nil || n != 1 {
			t.Fatalf("index count: %d, %v", n, err)
		}
		if v, err := d.Find(key); err != nil || v == nil || len(v) != 0 {
			t.Fatalf("index: %#v, %v", v, err)
		}
		d.Reset(data)
		e.Reset()
	}
}

func TestBlockTypeValidation(t *testing.T) {
	cfg := DefaultBlockCfg()
	buf := encodeBlock(t, cfg, [][]byte{[]byte("a"), []byte("b")}, [][]byte{nil, nil})
	end := len(buf) - SizeOfChecksum
	if got := binary.BigEndian.Uint16(buf[end-SizeOfUint16:]); got != 0 {
		t.Fatalf("data block type %d", got)
	}
	if want := []byte{1, 'a', 0, 0, 1, 'b', 0}; !bytes.Equal(buf[:len(want)], want) {
		t.Fatalf("data entry bytes %x, want %x", buf[:len(want)], want)
	}
	binary.BigEndian.PutUint16(buf[end-SizeOfUint16:], 2)
	binary.BigEndian.PutUint32(buf[end:], uint32(xxhash.Sum64(buf[:end])))
	if _, err := NewBlockDecoder(cfg, buf).KvCount(); !errors.Is(err, ErrInvalidTrailer) {
		t.Fatalf("unknown type: %v", err)
	}
}
