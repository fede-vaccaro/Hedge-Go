package block

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"

	"github.com/cespare/xxhash"
)

func encodeIndexBlock(t *testing.T, cfg BlockCfg, keys ...[]byte) []byte {
	t.Helper()
	e := NewIndexEncoder(cfg)
	for _, key := range keys {
		if err := e.Push(key, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Commit(); err != nil {
		t.Fatal(err)
	}
	return e.Bytes()
}

func TestIndexCursor(t *testing.T) {
	var cursor IndexCursor
	for _, tc := range []struct{ size, group, count int }{
		{4096, 4, 0}, {4096, 16, 1}, {4096, 1, 11}, {65536, 4, 180},
		{65537, 4, 179}, {128 << 10, 4, 401},
	} {
		t.Run(fmt.Sprint(tc.size, tc.group, tc.count), func(t *testing.T) {
			cfg := BlockCfg{BlockSize: tc.size, RestartGroupSize: tc.group}
			keys := make([][]byte, tc.count)
			for i := range keys {
				keys[i] = make([]byte, MaxKeyLen)
				binary.BigEndian.PutUint16(keys[i], uint16(2*i+1))
			}
			buf := encodeIndexBlock(t, cfg, keys...)
			first, last, count, err := cursor.Validate(cfg, buf)
			if err != nil || count != len(keys) {
				t.Fatalf("Validate count %d, error %v", count, err)
			}
			if count == 0 {
				if first != nil || last != nil {
					t.Fatal("empty block returned keys")
				}
			} else if !bytes.Equal(first, keys[0]) || !bytes.Equal(last, keys[count-1]) {
				t.Fatalf("wrong key range %x..%x", first, last)
			}

			target := make([]byte, MaxKeyLen)
			for i := range 2*count + 1 {
				binary.BigEndian.PutUint16(target, uint16(i))
				want, _ := slices.BinarySearchFunc(keys, target, bytes.Compare)
				if got, found := cursor.SeekGE(cfg, buf, target); got != want || found != (want < count) {
					t.Fatalf("target %d: got (%d,%v), want (%d,%v)", i, got, found, want, want < count)
				}
			}
		})
	}
}

func TestIndexCursorSharedBlocks(t *testing.T) {
	cfg := DefaultBlockCfg()
	buf := encodeIndexBlock(t, cfg, []byte("a"), []byte("ab"), []byte("b"), []byte("c"), []byte("d"))
	other := encodeIndexBlock(t, cfg, []byte("ab"), []byte("ac"), []byte("ad"))
	var cursor IndexCursor
	for _, block := range [][]byte{buf, other} {
		if _, _, _, err := cursor.Validate(cfg, block); err != nil {
			t.Fatal(err)
		}
	}

	target := []byte("ac")
	if allocs := testing.AllocsPerRun(1000, func() {
		cursor.SeekGE(cfg, buf, target)
		cursor.SeekGE(cfg, other, target)
	}); allocs != 0 {
		t.Fatalf("allocations per seek pair: %v", allocs)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var c IndexCursor
			for range 1000 {
				if got, ok := c.SeekGE(cfg, buf, target); got != 2 || !ok {
					t.Errorf("seek gap: got (%d,%v)", got, ok)
					return
				}
				if got, ok := c.SeekGE(cfg, other, target); got != 1 || !ok {
					t.Errorf("seek exact: got (%d,%v)", got, ok)
					return
				}
			}
		})
	}
	wg.Wait()
}

func rewriteChecksum(buf []byte) {
	end := len(buf) - SizeOfChecksum
	binary.BigEndian.PutUint32(buf[end:], uint32(xxhash.Sum64(buf[:end])))
}

func TestIndexCursorRejectsCorruptBlocks(t *testing.T) {
	var cursor IndexCursor
	cfg := BlockCfg{BlockSize: 22, RestartGroupSize: 2}
	data := encodeBlock(t, cfg, [][]byte{[]byte("a")}, [][]byte{nil})
	if _, _, _, err := cursor.Validate(cfg, data); !errors.Is(err, ErrInvalidTrailer) {
		t.Fatalf("data block: %v", err)
	}
	for _, size := range []int{22, 128 << 10} {
		cfg.BlockSize = size
		buf := encodeIndexBlock(t, cfg, []byte("aa"), []byte("ab"), []byte("b"))
		if _, _, _, err := cursor.Validate(cfg, buf[:size-1]); !errors.Is(err, ErrShortBlock) {
			t.Fatalf("short block: %v", err)
		}
		buf[size-1] ^= 1
		if _, _, _, err := cursor.Validate(cfg, buf); !errors.Is(err, ErrChecksumInvalid) {
			t.Fatalf("checksum: %v", err)
		}
		offsets := size - cfg.trailerLen(2)
		field := func(i int) int { return offsets + (i+1)*cfg.indexWidth() - 1 }
		for _, tc := range []struct {
			name  string
			pos   int
			value byte
		}{
			{"first offset", field(0), 1},
			{"repeated offset", field(1), 0},
			{"offset in delta", field(1), 4},
			{"wrong restart count", field(2), 3},
			{"wrong entry count", field(3), 4},
			{"unknown type", size - SizeOfChecksum - 1, 2},
			{"zero restart length", 0, 0},
			{"invalid prefix", 3, 3},
			{"long delta", 4, MaxKeyLen},
			{"duplicate delta", 5, 'a'},
			{"decreasing restart", 7, 'a'},
		} {
			bad := slices.Clone(buf)
			bad[tc.pos] = tc.value
			rewriteChecksum(bad)
			if _, _, _, err := cursor.Validate(cfg, bad); err == nil {
				t.Errorf("size %d: accepted %s", size, tc.name)
			}
		}

		bad := slices.Clone(buf)
		if size == 22 {
			bad[6] = 2
		} else {
			bad[8] = 1
		}
		rewriteChecksum(bad)
		if _, _, _, err := cursor.Validate(cfg, bad); err == nil {
			t.Errorf("size %d: accepted malformed tail", size)
		}
	}
}

func TestDecoderRejectsImpossibleValueLength(t *testing.T) {
	cfg := DefaultBlockCfg()
	key := []byte("a")
	buf := encodeBlock(t, cfg, [][]byte{key}, [][]byte{nil})
	for _, length := range []uint64{uint64(cfg.BlockSize - cfg.trailerLen(1)), ^uint64(0)} {
		binary.PutUvarint(buf[2:], length)
		rewriteChecksum(buf)
		if _, err := NewBlockDecoder(cfg, buf).Find(key); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("value length %d: %v", length, err)
		}
	}
}
