package sst

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"sort"
	"testing"
	"unsafe"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

func indexBenchKeys(shape string, n int) [][]byte {
	width := 24
	if shape == "uuidv4" || shape == "uuidv7" {
		width = 16
	}
	buf := make([]byte, width*n)
	rand.New(rand.NewSource(42)).Read(buf)
	keys := make([][]byte, n)
	for i := range keys {
		k := buf[i*width : (i+1)*width]
		switch shape {
		case "uuidv4":
			k[6] = 0x40 | k[6]&0x0f
			k[8] = 0x80 | k[8]&0x3f
		case "uuidv7":
			ms := 1_700_000_000_000 + uint64(i/1000)
			binary.BigEndian.PutUint32(k, uint32(ms>>16))
			binary.BigEndian.PutUint16(k[4:], uint16(ms))
			k[6] = 0x70 | k[6]&0x0f
			k[8] = 0x80 | k[8]&0x3f
		case "prefix16":
			copy(k, "tenant/00000001/")
		case "random24":
		default:
			panic(shape)
		}
		keys[i] = k
	}
	slices.SortFunc(keys, bytes.Compare)
	return keys
}

type indexVariant struct {
	name                                string
	find                                func([]byte) (int, bool)
	sharedBytes, readerBytes, metaBytes int
}

func encodedVariant(t testing.TB, builder *indexBuilder, cfg block.BlockCfg, name string) (indexVariant, *residentIndex) {
	t.Helper()
	buf := make([]byte, len(builder.blocks))
	copy(buf, builder.blocks)
	meta := make([]metaIndexEntry, len(buf)/cfg.BlockSize)
	packed := make([]byte, builder.metaIndexKeyBytes)
	idx, err := openIndex(cfg, buf, meta, packed)
	if err != nil {
		t.Fatal(err)
	}
	var cursor block.IndexCursor
	metaBytes := len(meta)*int(unsafe.Sizeof(metaIndexEntry{})) + len(packed)
	return indexVariant{
		name:        name,
		find:        func(key []byte) (int, bool) { return idx.findBlockID(&cursor, key) },
		sharedBytes: int(unsafe.Sizeof(idx)) + len(buf) + metaBytes,
		readerBytes: int(unsafe.Sizeof(cursor)),
		metaBytes:   metaBytes,
	}, &idx
}

func decoderVariant(t testing.TB, idx *residentIndex, v indexVariant) indexVariant {
	t.Helper()
	decoders := make([]*block.BlockDecoder, len(idx.meta))
	v.name = "decoder"
	v.readerBytes = int(unsafe.Sizeof(decoders)) + len(decoders)*int(unsafe.Sizeof(decoders[0]))
	for i := range decoders {
		d := block.NewBlockDecoder(idx.cfg, idx.indexBlock(i))
		it, err := d.BlockIter()
		if err != nil {
			t.Fatal(err)
		}
		decoders[i] = d
		offsets := reflect.ValueOf(d).Elem().FieldByName("offsets")
		v.readerBytes += int(unsafe.Sizeof(*d)) + cap(it.KeyRef()) + cap(it.ValueRef()) +
			offsets.Cap()*int(offsets.Type().Elem().Size())
	}
	v.find = func(key []byte) (int, bool) {
		i := idx.findIndexBlock(key)
		if i == len(idx.meta) {
			return idx.dataBlocks, false
		}
		_, local, found, err := decoders[i].SeekGE(key)
		if err != nil {
			t.Fatal(err)
		}
		return idx.meta[i].base + local, found
	}
	return v
}

type flatMaxima struct {
	keys  []byte
	width int
}

func (f *flatMaxima) find(key []byte) (int, bool) {
	n := len(f.keys) / f.width
	i := sort.Search(n, func(i int) bool {
		return bytes.Compare(f.keys[i*f.width:(i+1)*f.width], key) >= 0
	})
	return i, i < n
}

func indexVariants(t testing.TB, keys [][]byte) []indexVariant {
	t.Helper()
	cfg := block.DefaultBlockCfg()
	data := block.NewEncoder(cfg)
	short, full := newIndexBuilder(cfg), newIndexBuilder(cfg)
	var value [8 + 1 + 32]byte
	value[8] = byte(record.KindValue)
	var maxima [][]byte
	for i, k := range keys {
		binary.BigEndian.PutUint64(value[:], uint64(i))
		err := data.Push(k, value[:])
		if err == block.ErrBufferFull {
			last := keys[i-1]
			maxima = append(maxima, last)
			if err := short.add(last, k); err != nil {
				t.Fatal(err)
			}
			if err := full.push(last); err != nil {
				t.Fatal(err)
			}
			data.Reset()
			err = data.Push(k, value[:])
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := data.Commit(); err != nil {
		t.Fatal(err)
	}
	last := keys[len(keys)-1]
	maxima = append(maxima, last)
	for _, b := range []*indexBuilder{short, full} {
		if err := b.finish(last); err != nil {
			t.Fatal(err)
		}
	}

	inPlace, idx := encodedVariant(t, short, cfg, "in_place")
	encoded, _ := encodedVariant(t, full, cfg, "encoded_max")
	flat := flatMaxima{keys: bytes.Join(maxima, nil), width: len(last)}
	variants := []indexVariant{
		inPlace, decoderVariant(t, idx, inPlace), encoded,
		{name: "flat_max", find: flat.find, sharedBytes: int(unsafe.Sizeof(flat)) + cap(flat.keys)},
	}
	want := 0
	for _, k := range keys {
		for _, v := range variants {
			if got, ok := v.find(k); !ok || got != want {
				t.Fatalf("%s key %x: got (%d, %v), want block %d", v.name, k, got, ok, want)
			}
		}
		if bytes.Equal(k, maxima[want]) {
			want++
		}
	}
	return variants
}

func TestIndexVariantsAgree(t *testing.T) {
	indexVariants(t, indexBenchKeys("uuidv4", 100_000))
}

func BenchmarkFindBlockID(b *testing.B) {
	for _, tc := range []struct {
		shape string
		n     int
	}{
		{"uuidv4", 1_000_000},
		{"uuidv7", 1_000_000},
		{"random24", 1_000_000},
		{"prefix16", 1_000_000},
		{"uuidv4", 1000},
	} {
		b.Run(fmt.Sprintf("%s/keys=%d", tc.shape, tc.n), func(b *testing.B) {
			keys := indexBenchKeys(tc.shape, tc.n)
			variants := indexVariants(b, keys)
			rand.New(rand.NewSource(43)).Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
			for _, v := range variants {
				b.Run(v.name, func(b *testing.B) {
					b.ReportAllocs()
					i := 0
					for b.Loop() {
						v.find(keys[i])
						i++
						if i == len(keys) {
							i = 0
						}
					}
					b.ReportMetric(float64(v.metaBytes), "meta-B")
					b.ReportMetric(float64(v.readerBytes), "reader-B")
					b.ReportMetric(float64(v.sharedBytes), "shared-B")
				})
			}
		})
	}
}
