package cslbench

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"sync"
	"testing"

	"hedgedb/go/internal/db/memtable/skiplist"
)

type ByteKey []byte

func (b ByteKey) Less(o ByteKey) bool { return bytes.Compare(b, o) < 0 }
func (b ByteKey) Eq(o ByteKey) bool   { return bytes.Equal(b, o) }

const (
	n        = 500_000
	keyLen   = 24
	valueLen = 100
)

func key(buf []byte, i int) []byte {
	binary.BigEndian.PutUint64(buf, uint64(i)*0x9E3779B97F4A7C15)
	return buf
}

// keysFor pre-materialises the keys the old skiplist needs: it stores the key
// by value in the node, so every Add needs a key that outlives the call
func keysFor(count int) []ByteKey {
	ks := make([]ByteKey, count)
	for i := range ks {
		k := make([]byte, keyLen)
		ks[i] = ByteKey(key(k, i))
	}
	return ks
}

func BenchmarkOldAdd(b *testing.B) {
	ks := keysFor(n)
	value := make([]byte, valueLen)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		s := NewConcurrentSkipList[ByteKey, []byte](0.5)
		for _, k := range ks {
			s.Add(k, value)
		}
	}

	b.StopTimer()
	b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "keys/s")
}

func BenchmarkNewPut(b *testing.B) {
	ks := keysFor(n)
	value := make([]byte, valueLen)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		b.StopTimer()
		cfg := skiplist.DefaultConfig()
		cfg.ArenaSize = 256 << 20
		s, err := skiplist.New(cfg)
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()

		for i, k := range ks {
			if err := s.Put(k, value, uint64(i+1), skiplist.KindValue); err != nil {
				b.Fatal(err)
			}
		}

		b.StopTimer()
		s.Close()
		b.StartTimer()
	}

	b.StopTimer()
	b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "keys/s")
}

func threadCounts() []int {
	var c []int
	for t := 1; t <= runtime.GOMAXPROCS(0); t *= 2 {
		c = append(c, t)
	}
	return c
}

func BenchmarkOldAddConcurrent(b *testing.B) {
	ks := keysFor(n)
	value := make([]byte, valueLen)

	for _, threads := range threadCounts() {
		b.Run(fmt.Sprintf("threads=%d", threads), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				s := NewConcurrentSkipList[ByteKey, []byte](0.5)
				var wg sync.WaitGroup
				for t := range threads {
					wg.Add(1)
					go func(t int) {
						defer wg.Done()
						for i := t; i < len(ks); i += threads {
							s.Add(ks[i], value)
						}
					}(t)
				}
				wg.Wait()
			}

			b.StopTimer()
			b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "keys/s")
		})
	}
}

func BenchmarkNewPutConcurrent(b *testing.B) {
	ks := keysFor(n)
	value := make([]byte, valueLen)

	for _, threads := range threadCounts() {
		b.Run(fmt.Sprintf("threads=%d", threads), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				b.StopTimer()
				cfg := skiplist.DefaultConfig()
				cfg.ArenaSize = 256 << 20
				s, err := skiplist.New(cfg)
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()

				var wg sync.WaitGroup
				for t := range threads {
					wg.Add(1)
					go func(t int) {
						defer wg.Done()
						for i := t; i < len(ks); i += threads {
							if err := s.Put(ks[i], value, uint64(i+1), skiplist.KindValue); err != nil {
								b.Error(err)
								return
							}
						}
					}(t)
				}
				wg.Wait()

				b.StopTimer()
				s.Close()
				b.StartTimer()
			}

			b.StopTimer()
			b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "keys/s")
		})
	}
}

// BenchmarkOldAddInt64 is the original benchmark's shape: KeyType is an int64,
// so a comparison is one instruction and there is no key to copy. It is the
// number the old package reported, and it is not comparable with a byte-key
// memtable
func BenchmarkOldAddInt64(b *testing.B) {
	values := make([]KeyType, n)
	for i := range values {
		values[i] = KeyType(uint64(i) * 0x9E3779B97F4A7C15)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		s := NewConcurrentSkipList[KeyType, struct{}](0.5)
		for _, v := range values {
			s.Add(v, struct{}{})
		}
	}

	b.StopTimer()
	b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "keys/s")
}
