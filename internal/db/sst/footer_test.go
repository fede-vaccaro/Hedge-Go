package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"

	"hedgedb/go/internal/db/block"

	"github.com/cespare/xxhash"
)

func testFooter() footer {
	return footer{
		cfg:               block.DefaultBlockCfg(),
		indexOffset:       4 * 4096,
		qfOffset:          6 * 4096,
		qfSize:            216,
		dataBlocks:        4,
		indexBlocks:       2,
		metaIndexKeyBytes: 7,
		indexedKeys:       91,
		minSeqNr:          42,
		maxSeqNr:          math.MaxUint64,
		smallest:          []byte{0},
		largest:           []byte("zoo"),
	}
}

func TestFooterRoundTrip(t *testing.T) {
	key := bytes.Repeat([]byte{0xff}, block.MaxKeyLen)
	single := footer{
		cfg:         block.BlockCfg{BlockSize: 128 << 10, RestartGroupSize: 8},
		indexOffset: 128 << 10,
		dataBlocks:  1, indexBlocks: 1, indexedKeys: 1,
		metaIndexKeyBytes: len(key),
		smallest:          key, largest: key,
	}
	for _, want := range []footer{testFooter(), single} {
		size := want.indexOffset + int64(want.indexBlocks*want.cfg.BlockSize) + want.qfSize + footerSize
		buf, err := encodeFooter(want, size)
		if err != nil {
			t.Fatal(err)
		}
		if len(buf) != 620 || string(buf[:8]) != "HedgeSST" ||
			binary.BigEndian.Uint32(buf[8:]) != 1 || binary.BigEndian.Uint64(buf[80:]) != want.indexedKeys {
			t.Fatal("unexpected v1 footer format")
		}
		got, err := decodeFooter(buf, size)
		if err != nil {
			t.Fatal(err)
		}
		clear(buf)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	}
}

func TestFooterCorruption(t *testing.T) {
	f := testFooter()
	size := f.qfOffset + f.qfSize + footerSize
	buf, err := encodeFooter(f, size)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{nil, buf[:footerSize-1], slices.Concat(buf, []byte{0})} {
		if _, err := decodeFooter(bad, size); err == nil {
			t.Errorf("accepted %d footer bytes", len(bad))
		}
	}
	for _, n := range []int64{math.MinInt64, 0, footerSize - 1, size - 1, size + 1, math.MaxInt64} {
		if _, err := decodeFooter(buf, n); err == nil {
			t.Errorf("accepted file size %d", n)
		}
	}
	for i := range buf {
		buf[i] ^= 1
		if _, err := decodeFooter(buf, size); !errors.Is(err, block.ErrChecksumInvalid) {
			t.Fatalf("corrupted byte %d: %v", i, err)
		}
		buf[i] ^= 1
	}
	be := binary.BigEndian
	for _, tc := range []struct {
		name string
		edit func([]byte)
	}{
		{"magic", func(b []byte) { b[0]++ }},
		{"version", func(b []byte) { be.PutUint32(b[8:], footerVersion+1) }},
		{"block size", func(b []byte) { be.PutUint32(b[12:], 0) }},
		{"restart group", func(b []byte) { be.PutUint64(b[16:], 3) }},
		{"data offset", func(b []byte) { be.PutUint64(b[24:], 1) }},
		{"misaligned index", func(b []byte) { be.PutUint64(b[32:], uint64(f.indexOffset)+1) }},
		{"index past EOF", func(b []byte) { be.PutUint64(b[32:], uint64(size)+1) }},
		{"index overflow", func(b []byte) { be.PutUint64(b[32:], math.MaxUint64) }},
		{"missing filter offset", func(b []byte) { be.PutUint64(b[40:], 0) }},
		{"missing filter length", func(b []byte) { be.PutUint64(b[48:], 0) }},
		{"filter overflow", func(b []byte) { be.PutUint64(b[48:], math.MaxInt64) }},
		{"overlapping filter", func(b []byte) {
			be.PutUint64(b[40:], uint64(f.indexOffset))
			be.PutUint64(b[48:], uint64(size-footerSize-f.indexOffset))
		}},
		{"data blocks", func(b []byte) { be.PutUint64(b[56:], 5) }},
		{"block count wraparound", func(b []byte) { be.PutUint64(b[56:], 1<<52+4) }},
		{"index blocks", func(b []byte) { be.PutUint64(b[64:], 0) }},
		{"packed keys short", func(b []byte) { be.PutUint64(b[72:], 3) }},
		{"packed keys long", func(b []byte) { be.PutUint64(b[72:], 259) }},
		{"packed keys overflow", func(b []byte) { be.PutUint64(b[72:], math.MaxUint64) }},
		{"too few keys", func(b []byte) { be.PutUint64(b[80:], 3) }},
		{"too many keys", func(b []byte) { be.PutUint64(b[80:], math.MaxUint64) }},
		{"reversed sequences", func(b []byte) { be.PutUint64(b[96:], 41) }},
		{"empty key", func(b []byte) { b[footerSmallest] = 0 }},
		{"reversed keys", func(b []byte) { b[footerSmallest+1] = 0xff }},
	} {
		bad := slices.Clone(buf)
		tc.edit(bad)
		be.PutUint32(bad[footerChecksum:], uint32(xxhash.Sum64(bad[:footerChecksum])))
		if _, err := decodeFooter(bad, size); err == nil || errors.Is(err, block.ErrChecksumInvalid) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func TestEncodeFooterBounds(t *testing.T) {
	f := testFooter()
	f.smallest = make([]byte, block.MaxKeyLen+1)
	if _, err := encodeFooter(f, f.qfOffset+f.qfSize+footerSize); err == nil {
		t.Fatal("accepted oversized key")
	}
	if math.MaxInt <= math.MaxUint32 {
		return
	}
	blocks := math.MaxUint32 / block.MaxKeyLen
	f = footer{
		cfg:         block.DefaultBlockCfg(),
		indexOffset: int64(blocks) * 4096,
		dataBlocks:  blocks, indexBlocks: blocks, indexedKeys: uint64(blocks),
		metaIndexKeyBytes: blocks * block.MaxKeyLen,
		smallest:          []byte{0}, largest: bytes.Repeat([]byte{0xff}, block.MaxKeyLen),
	}
	size := 2*f.indexOffset + footerSize
	if _, err := encodeFooter(f, size); err != nil {
		t.Fatal(err)
	}
	f.indexBlocks++
	f.dataBlocks++
	f.indexedKeys++
	f.indexOffset += 4096
	f.metaIndexKeyBytes++
	if _, err := encodeFooter(f, size+8192); err == nil {
		t.Fatal("accepted more than 32 bits of meta-index key offsets")
	}
}
