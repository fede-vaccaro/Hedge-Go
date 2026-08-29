package block

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"testing"
)

// More pairs than a block can hold, so every benchmark fills one up
const benchNumPairs = 512

type benchCase struct {
	keyLen    int
	sharedLen int
	valueLen  int
}

// key24/value100 are the sizes the C++ benchtool runs with
var benchCases = []benchCase{
	{16, 4, 16},
	{24, 8, 100},
	{32, 8, 512},
}

func (c benchCase) String() string {
	return fmt.Sprintf("key%d_value%d", c.keyLen, c.valueLen)
}

func (c benchCase) dist() dataDistribution {
	return dataDistribution{
		keyLength:    numericRange{c.keyLen, c.keyLen},
		sharedPrefix: numericRange{c.sharedLen, c.sharedLen},
		valueLength:  numericRange{c.valueLen, c.valueLen},
	}
}

func benchPairs(c benchCase) (keys, values [][]byte) {
	rng := newRNG()
	dist := c.dist()

	keys = dist.generateKeys(rng, benchNumPairs)
	values = make([][]byte, len(keys))
	for i := range values {
		values[i] = generateRandValue(rng, dist.valueLength.sample(rng))
	}
	return keys, values
}

// benchBlock encodes one committed block and returns it with the pairs that fit
func benchBlock(b *testing.B, cfg BlockCfg, c benchCase) ([]byte, [][]byte, [][]byte) {
	b.Helper()

	keys, values := benchPairs(c)

	e := NewEncoder(cfg)
	inserted := 0
	for i := range keys {
		err := e.Push(keys[i], values[i])
		if errors.Is(err, ErrBufferFull) {
			break
		}
		if err != nil {
			b.Fatalf("Push(%d): %v", i, err)
		}
		inserted++
	}
	if inserted == len(keys) {
		if err := e.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}

	return e.Bytes(), keys[:inserted], values[:inserted]
}

var sink int

func BenchmarkBlockEncode(b *testing.B) {
	cfg := DefaultBlockCfg()

	for _, c := range benchCases {
		b.Run(c.String(), func(b *testing.B) {
			keys, values := benchPairs(c)
			e := NewEncoder(cfg)

			var encoded int
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				e.Reset()
				for i := range keys {
					err := e.Push(keys[i], values[i])
					if err != nil {
						if !errors.Is(err, ErrBufferFull) {
							b.Fatalf("Push(%d): %v", i, err)
						}
						break
					}
					encoded++
				}
			}

			b.StopTimer()
			reportKeyRate(b, encoded)
		})
	}
}

// BenchmarkBlockIterate decodes a whole block from scratch, checksum included
func BenchmarkBlockIterate(b *testing.B) {
	cfg := DefaultBlockCfg()

	for _, c := range benchCases {
		b.Run(c.String(), func(b *testing.B) {
			block, _, _ := benchBlock(b, cfg, c)
			d := NewBlockDecoder(cfg, block)

			var decoded int
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				d.Reset(block)
				all, err := d.All()
				if err != nil {
					b.Fatalf("All: %v", err)
				}
				for k, v := range all {
					sink += len(k) + len(v)
					decoded++
				}
				if err := d.Err(); err != nil {
					b.Fatalf("iterating the block: %v", err)
				}
			}

			b.StopTimer()
			reportKeyRate(b, decoded)
		})
	}
}

// BenchmarkBlockIterateDirect walks the block through BlockIter and Forward:
// the same traversal as BenchmarkBlockIterate, without the All closure
func BenchmarkBlockIterateDirect(b *testing.B) {
	cfg := DefaultBlockCfg()

	for _, c := range benchCases {
		b.Run(c.String(), func(b *testing.B) {
			block, _, _ := benchBlock(b, cfg, c)
			d := NewBlockDecoder(cfg, block)

			var decoded int
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				d.Reset(block)
				it, err := d.BlockIter()
				if err != nil {
					b.Fatalf("BlockIter: %v", err)
				}

				for {
					err := it.Forward()
					if err != nil {
						if !errors.Is(err, io.EOF) {
							b.Fatalf("Forward: %v", err)
						}
						break
					}
					sink += len(it.KeyRef()) + len(it.ValueRef())
					decoded++
				}
			}

			b.StopTimer()
			reportKeyRate(b, decoded)
		})
	}
}

// Lookup strategies compared by BenchmarkBlockFind
var findStrategies = []struct {
	name string
	find func(*BlockDecoder, []byte) ([]byte, error)
}{
	{"binary_restarts", (*BlockDecoder).Find},
	{"linear_restarts", findLinearRestarts},
	{"full_scan", findFullScan},
	{"binary_restarts_skip_values", findSkipValues},
}

// findLinearRestarts walks the restart offsets instead of binary searching them
func findLinearRestarts(d *BlockDecoder, target []byte) ([]byte, error) {
	offsIdx := -1
	for n := range d.offsets {
		offs := int(d.offsets[n])
		keySize := DecodeKeySize(d.buf[offs])
		if bytes.Compare(d.buf[offs+SizeOfByte:offs+SizeOfByte+keySize], target) > 0 {
			break
		}
		offsIdx = n
	}

	if offsIdx < 0 {
		return nil, nil
	}

	it := NewBlockIterator(
		d.buf[d.offsets[offsIdx]:],
		offsIdx*d.cfg.RestartGroupSize,
		int(d.footer.KvCount),
		d.cfg.RestartGroupSize)

	for {
		err := it.Forward()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if bytes.Equal(it.KeyRef(), target) {
			return slices.Clone(it.ValueRef()), nil
		}
		if it.IsRestartGroupFullyRead() {
			break
		}
	}
	return nil, nil
}

// findFullScan ignores the restart offsets and decodes the block from the start
func findFullScan(d *BlockDecoder, target []byte) ([]byte, error) {
	it := NewBlockIterator(d.buf, 0, int(d.footer.KvCount), d.cfg.RestartGroupSize)

	for {
		err := it.Forward()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if bytes.Equal(it.KeyRef(), target) {
			return slices.Clone(it.ValueRef()), nil
		}
	}
	return nil, nil
}

// findSkipValues scans the restart group over the raw buffer, stepping over the
// value bytes instead of copying every one of them out
func findSkipValues(d *BlockDecoder, target []byte) ([]byte, error) {
	offsIdx := sort.Search(len(d.offsets), func(n int) bool {
		offs := int(d.offsets[n])
		keySize := DecodeKeySize(d.buf[offs])
		return bytes.Compare(d.buf[offs+SizeOfByte:offs+SizeOfByte+keySize], target) > 0
	}) - 1

	if offsIdx < 0 {
		return nil, nil
	}

	var key [MaxKeyLen]byte
	keyLen := 0
	pos := int(d.offsets[offsIdx])
	firstKv := offsIdx * d.cfg.RestartGroupSize

	for kv := firstKv; kv < int(d.footer.KvCount) && kv-firstKv < d.cfg.RestartGroupSize; kv++ {
		if kv == firstKv {
			keyLen = DecodeKeySize(d.buf[pos])
			pos += SizeOfByte
			copy(key[:keyLen], d.buf[pos:pos+keyLen])
			pos += keyLen
		} else {
			sharedPrefixLen := DecodeKeySize(d.buf[pos])
			deltaLen := DecodeKeySize(d.buf[pos+SizeOfByte])
			pos += 2 * SizeOfByte
			copy(key[sharedPrefixLen:], d.buf[pos:pos+deltaLen])
			pos += deltaLen
			keyLen = sharedPrefixLen + deltaLen
		}

		valueLen, n := binary.Uvarint(d.buf[pos:])
		pos += n

		if bytes.Equal(key[:keyLen], target) {
			return slices.Clone(d.buf[pos : pos+int(valueLen)]), nil
		}
		pos += int(valueLen)
	}
	return nil, nil
}

func BenchmarkBlockFind(b *testing.B) {
	cfg := DefaultBlockCfg()

	for _, c := range benchCases {
		block, keys, _ := benchBlock(b, cfg, c)

		for _, strategy := range findStrategies {
			b.Run(c.String()+"/"+strategy.name, func(b *testing.B) {
				d := NewBlockDecoder(cfg, block)
				if _, err := d.Find(keys[0]); err != nil {
					b.Fatalf("Find: %v", err)
				}

				b.ReportAllocs()
				b.ResetTimer()

				for i := range b.N {
					key := keys[i%len(keys)]
					value, err := strategy.find(d, key)
					if err != nil {
						b.Fatalf("Find(%q): %v", key, err)
					}
					if value == nil {
						b.Fatalf("Find(%q) found nothing", key)
					}
					sink += len(value)
				}

				b.StopTimer()
				reportKeyRate(b, b.N)
			})
		}
	}
}

func reportKeyRate(b *testing.B, keys int) {
	b.Helper()

	b.ReportMetric(float64(keys)/b.Elapsed().Seconds(), "keys/s")
	b.ReportMetric(float64(keys)/float64(b.N), "keys/op")
}

// TestFindStrategiesAgree guards the benchmark: a faster lookup is only
// meaningful if it returns what Find returns
func TestFindStrategiesAgree(t *testing.T) {
	cfg := DefaultBlockCfg()
	dist := dataDistribution{numericRange{16, 32}, numericRange{1, 6}, numericRange{16, 256}}

	rng := newRNG()
	keys := dist.generateKeys(rng, 512)
	values := make([][]byte, len(keys))
	for i := range values {
		values[i] = generateRandValue(rng, dist.valueLength.sample(rng))
	}

	e := NewEncoder(cfg)
	inserted := 0
	for i := range keys {
		err := e.Push(keys[i], values[i])
		if errors.Is(err, ErrBufferFull) {
			break
		}
		if err != nil {
			t.Fatalf("Push(%d): %v", i, err)
		}
		inserted++
	}
	if inserted == 0 || inserted == len(keys) {
		t.Fatalf("expected the block to fill up, but it took %d of %d pairs", inserted, len(keys))
	}

	d := NewBlockDecoder(cfg, e.Bytes())

	for _, strategy := range findStrategies {
		t.Run(strategy.name, func(t *testing.T) {
			for i := range keys {
				got, err := strategy.find(d, keys[i])
				if err != nil {
					t.Fatalf("find(%q): %v", keys[i], err)
				}
				if i < inserted {
					if !bytes.Equal(got, values[i]) {
						t.Fatalf("find(key %d) returned %d bytes, want the %d written", i, len(got), len(values[i]))
					}
					continue
				}
				if got != nil {
					t.Fatalf("find(key %d) found %d bytes for a key that was never pushed", i, len(got))
				}
			}

			for _, missing := range []string{"", "0", "zzzz", "ffffffffffffffffffffffffffffffff"} {
				if got, err := strategy.find(d, []byte(missing)); err != nil || got != nil {
					t.Errorf("find(%q) = %q, %v; want nil, nil", missing, got, err)
				}
			}
		})
	}
}
