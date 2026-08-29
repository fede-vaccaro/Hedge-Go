package wal

import (
	"fmt"
	"testing"
)

type benchCase struct {
	keyLen   int
	valueLen int
}

// key24/value100 are the sizes the C++ benchtool runs with
var benchCases = []benchCase{
	{16, 16},
	{24, 100},
	{32, 4096},
}

func (c benchCase) String() string {
	return fmt.Sprintf("key%d_value%d", c.keyLen, c.valueLen)
}

// A benchmark appends for as long as it is asked to, so the log is recycled
// once it reaches this size instead of growing until the disk fills up
const benchFileSizeCap = 64 << 20

func reportEntryRate(b *testing.B, entries int, entryBytes int) {
	b.Helper()

	elapsed := b.Elapsed().Seconds()
	b.ReportMetric(float64(entries)/elapsed, "entries/s")
	b.ReportMetric(float64(entries*entryBytes)/elapsed/(1<<20), "MiB/s")
}

// benchWAL opens a single-threaded WAL over a temporary directory
func benchWAL(b *testing.B, sizeHint int64) *WAL {
	b.Helper()

	w, err := New(Config{BasePath: b.TempDir(), NThreads: 1, FileSizeHint: sizeHint})
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	b.Cleanup(func() {
		if err := w.Close(); err != nil {
			b.Errorf("Close: %v", err)
		}
	})
	return w
}

func BenchmarkWALAppend(b *testing.B) {
	rng := newRNG()

	for _, c := range benchCases {
		b.Run(c.String(), func(b *testing.B) {
			key := generateRandBytes(rng, c.keyLen)
			value := generateRandBytes(rng, c.valueLen)

			entryBytes := EntryLen(c.keyLen, c.valueLen)
			w := benchWAL(b, min(int64(b.N)*int64(entryBytes), benchFileSizeCap))

			// One Reset every benchFileSizeCap bytes, which at these entry
			// sizes is once every few hundred thousand appends
			entriesPerReset := benchFileSizeCap / entryBytes

			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				if i > 0 && i%entriesPerReset == 0 {
					if err := w.Reset(); err != nil {
						b.Fatalf("Reset: %v", err)
					}
				}
				if err := w.Append(0, uint64(i), key, value); err != nil {
					b.Fatalf("Append %d: %v", i, err)
				}
			}

			b.StopTimer()
			reportEntryRate(b, b.N, entryBytes)
		})
	}
}

// BenchmarkWALSerialize isolates serializing an entry, checksum included, from
// the write syscall, so a regression can be pinned on one or the other
func BenchmarkWALSerialize(b *testing.B) {
	rng := newRNG()

	for _, c := range benchCases {
		b.Run(c.String(), func(b *testing.B) {
			key := generateRandBytes(rng, c.keyLen)
			value := generateRandBytes(rng, c.valueLen)

			entryBytes := EntryLen(c.keyLen, c.valueLen)
			wf := walFile{walFileState: newWalFileState(nil)}

			var entry []byte
			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				entry = wf.encodeEntry(uint64(i), key, value)
			}

			b.StopTimer()
			if len(entry) != entryBytes {
				b.Fatalf("entry is %d bytes, want %d", len(entry), entryBytes)
			}
			reportEntryRate(b, b.N, entryBytes)
		})
	}
}
