package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"hedgedb/go/internal/db/keys"

	"github.com/cespare/xxhash"
)

const testSeed = 4242

func newRNG() *rand.Rand {
	return rand.New(rand.NewPCG(testSeed, testSeed))
}

var charSet = []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

func generateRandBytes(rng *rand.Rand, size int) []byte {
	v := make([]byte, size)
	for i := range v {
		v[i] = charSet[rng.IntN(len(charSet))]
	}
	return v
}

type decodedEntry struct {
	seqNr uint64
	key   []byte
	value []byte
}

// decodeEntry reads one entry off buf, mirroring appendEntry field by field and
// verifying its checksum. It returns the entry and how many bytes it spanned
func decodeEntry(t *testing.T, buf []byte, pos int) (decodedEntry, int) {
	t.Helper()

	start := pos

	if pos+SizeOfSeqNr > len(buf) {
		t.Fatalf("entry at %d: truncated sequence number", start)
	}
	encodedSeqNr := binary.BigEndian.Uint64(buf[pos:])
	if encodedSeqNr == 0 {
		t.Fatalf("entry at %d: sequence number is 0, which marks an unwritten region", start)
	}
	pos += SizeOfSeqNr

	if pos+SizeOfKeyLen > len(buf) {
		t.Fatalf("entry at %d: truncated key length", start)
	}
	keyLen := keys.DecodeKeySize(buf[pos])
	pos += SizeOfKeyLen

	if keyLen < keys.MinKeyLen || keyLen > keys.MaxKeyLen {
		t.Fatalf("entry at %d: decoded key length %d out of bounds", start, keyLen)
	}
	if pos+keyLen > len(buf) {
		t.Fatalf("entry at %d: truncated key", start)
	}
	key := buf[pos : pos+keyLen]
	pos += keyLen

	if pos+SizeOfValueLen > len(buf) {
		t.Fatalf("entry at %d: truncated value length", start)
	}
	valueLen := int(binary.BigEndian.Uint16(buf[pos:]))
	pos += SizeOfValueLen

	if pos+valueLen > len(buf) {
		t.Fatalf("entry at %d: truncated value", start)
	}
	value := buf[pos : pos+valueLen]
	pos += valueLen

	if pos+SizeOfChecksum > len(buf) {
		t.Fatalf("entry at %d: truncated checksum", start)
	}
	checksum := binary.BigEndian.Uint32(buf[pos:])
	computed := uint32(xxhash.Sum64(buf[start:pos]))
	if checksum != computed {
		t.Fatalf("entry at %d: checksum is %d, want %d", start, checksum, computed)
	}
	pos += SizeOfChecksum

	if got, want := pos-start, EntryLen(keyLen, valueLen); got != want {
		t.Fatalf("entry at %d: spans %d bytes, want %d", start, got, want)
	}

	return decodedEntry{seqNr: decodeSeqNr(encodedSeqNr), key: key, value: value}, pos
}

// decodeFile decodes every entry of one log file
func decodeFile(t *testing.T, path string) []decodedEntry {
	t.Helper()

	buf, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %q: %v", path, err)
	}

	var entries []decodedEntry
	for pos := 0; pos < len(buf); {
		var entry decodedEntry
		entry, pos = decodeEntry(t, buf, pos)
		entries = append(entries, entry)
	}
	return entries
}

func newTestWAL(t *testing.T, cfg Config) *WAL {
	t.Helper()

	w, err := New(cfg)
	if err != nil {
		t.Fatalf("New(%+v): %v", cfg, err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("Close: %v", err)
		}
	})
	return w
}

func TestNewCreatesFiles(t *testing.T) {
	dir := t.TempDir()
	const nThreads, slotIdx = 4, 2

	newTestWAL(t, Config{BasePath: dir, SlotIdx: slotIdx, NThreads: nThreads, FileSizeHint: 1 << 20})

	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %q: %v", dir, err)
	}
	if len(dirEntries) != nThreads {
		t.Fatalf("directory holds %d files, want %d", len(dirEntries), nThreads)
	}

	for i := range nThreads {
		name := FileName(i, slotIdx)
		if want := fmt.Sprintf("log.%d.2", i); name != want {
			t.Fatalf("FileName(%d, %d) is %q, want %q", i, slotIdx, name, want)
		}

		// A pre-allocated but empty file must still report a zero size, so that
		// appends land at offset 0 and replay sees no trailing zeros
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("stat %q: %v", name, err)
		}
		if info.Size() != 0 {
			t.Fatalf("%q is %d bytes, want 0", name, info.Size())
		}
	}
}

func TestNewCreatesMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db", "wal")

	newTestWAL(t, Config{BasePath: dir, NThreads: 1})

	if _, err := os.Stat(filepath.Join(dir, FileName(0, 0))); err != nil {
		t.Fatalf("wal file was not created under a missing directory: %v", err)
	}
}

func TestNewReopensWithoutTruncating(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{BasePath: dir, NThreads: 1, FileSizeHint: 1 << 16}

	w := newTestWAL(t, cfg)
	if err := w.Append(0, 7, []byte("key"), []byte("value")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	newTestWAL(t, cfg)

	entries := decodeFile(t, filepath.Join(dir, FileName(0, 0)))
	if len(entries) != 1 {
		t.Fatalf("file holds %d entries after reopening, want 1", len(entries))
	}
	if entries[0].seqNr != 7 {
		t.Fatalf("entry sequence number is %d, want 7", entries[0].seqNr)
	}
}

func TestNewValidation(t *testing.T) {
	dir := t.TempDir()

	tests := []struct {
		name string
		cfg  Config
		want error
	}{
		{"empty base path", Config{NThreads: 1}, ErrInvalidBasePath},
		{"zero threads", Config{BasePath: dir}, ErrInvalidNThreads},
		{"negative threads", Config{BasePath: dir, NThreads: -1}, ErrInvalidNThreads},
		{"negative size hint", Config{BasePath: dir, NThreads: 1, FileSizeHint: -1}, ErrInvalidSizeHint},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w, err := New(tt.cfg)
			if !errors.Is(err, tt.want) {
				t.Fatalf("New returned %v, want %v", err, tt.want)
			}
			if w != nil {
				t.Fatal("New returned a WAL along with an error")
			}
		})
	}
}

func TestAppendEntryFormat(t *testing.T) {
	dir := t.TempDir()
	w := newTestWAL(t, Config{BasePath: dir, NThreads: 1, FileSizeHint: 1 << 16})

	const seqNr = 41
	key, value := []byte("some-key"), []byte("some-value")

	if err := w.Append(0, seqNr, key, value); err != nil {
		t.Fatalf("Append: %v", err)
	}

	buf, err := os.ReadFile(filepath.Join(dir, FileName(0, 0)))
	if err != nil {
		t.Fatalf("reading wal file: %v", err)
	}
	if got, want := len(buf), EntryLen(len(key), len(value)); got != want {
		t.Fatalf("file is %d bytes, want %d", got, want)
	}

	// The sequence number is stored shifted by one, so 0 keeps meaning "unwritten"
	if got := binary.BigEndian.Uint64(buf); got != seqNr+1 {
		t.Fatalf("encoded sequence number is %d, want %d", got, seqNr+1)
	}

	entry, pos := decodeEntry(t, buf, 0)
	if pos != len(buf) {
		t.Fatalf("entry ends at %d, want %d", pos, len(buf))
	}
	if entry.seqNr != seqNr {
		t.Fatalf("sequence number is %d, want %d", entry.seqNr, seqNr)
	}
	if !bytes.Equal(entry.key, key) {
		t.Fatalf("key is %q, want %q", entry.key, key)
	}
	if !bytes.Equal(entry.value, value) {
		t.Fatalf("value is %q, want %q", entry.value, value)
	}

	if got, err := w.BytesWritten(0); err != nil || got != uint64(len(buf)) {
		t.Fatalf("BytesWritten is (%d, %v), want (%d, nil)", got, err, len(buf))
	}
}

func TestAppendZeroSeqNrIsNeverZeroOnDisk(t *testing.T) {
	dir := t.TempDir()
	w := newTestWAL(t, Config{BasePath: dir, NThreads: 1})

	if err := w.Append(0, 0, []byte("k"), nil); err != nil {
		t.Fatalf("Append: %v", err)
	}

	buf, err := os.ReadFile(filepath.Join(dir, FileName(0, 0)))
	if err != nil {
		t.Fatalf("reading wal file: %v", err)
	}
	if got := binary.BigEndian.Uint64(buf); got != 1 {
		t.Fatalf("sequence number 0 was stored as %d, want 1", got)
	}
}

func TestAppendRoundTrip(t *testing.T) {
	dir := t.TempDir()
	w := newTestWAL(t, Config{BasePath: dir, NThreads: 1, FileSizeHint: 1 << 20})

	rng := newRNG()
	const entryCount = 2000

	type kv struct{ key, value []byte }
	written := make([]kv, 0, entryCount)
	expectedBytes := 0

	for i := range entryCount {
		key := generateRandBytes(rng, keys.MinKeyLen+rng.IntN(keys.MaxKeyLen-keys.MinKeyLen+1))
		value := generateRandBytes(rng, rng.IntN(4096))

		if err := w.Append(0, uint64(i), key, value); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}

		written = append(written, kv{key, value})
		expectedBytes += EntryLen(len(key), len(value))
	}

	entries := decodeFile(t, filepath.Join(dir, FileName(0, 0)))
	if len(entries) != entryCount {
		t.Fatalf("file holds %d entries, want %d", len(entries), entryCount)
	}

	for i, entry := range entries {
		if entry.seqNr != uint64(i) {
			t.Fatalf("entry %d: sequence number is %d, want %d", i, entry.seqNr, i)
		}
		if !bytes.Equal(entry.key, written[i].key) {
			t.Fatalf("entry %d: key is %q, want %q", i, entry.key, written[i].key)
		}
		if !bytes.Equal(entry.value, written[i].value) {
			t.Fatalf("entry %d: value is %q, want %q", i, entry.value, written[i].value)
		}
	}

	if got, err := w.BytesWritten(0); err != nil || got != uint64(expectedBytes) {
		t.Fatalf("BytesWritten is (%d, %v), want (%d, nil)", got, err, expectedBytes)
	}
}

func TestAppendEmptyValue(t *testing.T) {
	dir := t.TempDir()
	w := newTestWAL(t, Config{BasePath: dir, NThreads: 1})

	if err := w.Append(0, 1, []byte("k"), nil); err != nil {
		t.Fatalf("Append: %v", err)
	}

	entries := decodeFile(t, filepath.Join(dir, FileName(0, 0)))
	if len(entries) != 1 {
		t.Fatalf("file holds %d entries, want 1", len(entries))
	}
	if len(entries[0].value) != 0 {
		t.Fatalf("value is %q, want empty", entries[0].value)
	}
}

func TestAppendMaxSizes(t *testing.T) {
	dir := t.TempDir()
	w := newTestWAL(t, Config{BasePath: dir, NThreads: 1})

	rng := newRNG()
	key := generateRandBytes(rng, keys.MaxKeyLen)
	value := generateRandBytes(rng, MaxValueLen)

	if err := w.Append(0, 1, key, value); err != nil {
		t.Fatalf("Append: %v", err)
	}

	entries := decodeFile(t, filepath.Join(dir, FileName(0, 0)))
	if len(entries) != 1 {
		t.Fatalf("file holds %d entries, want 1", len(entries))
	}
	if !bytes.Equal(entries[0].key, key) || !bytes.Equal(entries[0].value, value) {
		t.Fatal("maximum sized key or value did not round trip")
	}
}

func TestAppendValidation(t *testing.T) {
	dir := t.TempDir()
	w := newTestWAL(t, Config{BasePath: dir, NThreads: 2})

	tests := []struct {
		name      string
		threadIdx int
		seqNr     uint64
		key       []byte
		value     []byte
		want      error
	}{
		{"negative thread index", -1, 0, []byte("k"), nil, ErrInvalidThreadIdx},
		{"thread index past the last file", 2, 0, []byte("k"), nil, ErrInvalidThreadIdx},
		{"empty key", 0, 0, nil, nil, keys.ErrInvalidKeyLen},
		{"oversized key", 0, 0, make([]byte, keys.MaxKeyLen+1), nil, keys.ErrInvalidKeyLen},
		{"oversized value", 0, 0, []byte("k"), make([]byte, MaxValueLen+1), ErrValueTooLarge},
		{"sequence number overflow", 0, math.MaxUint64, []byte("k"), nil, ErrSeqNrOverflow},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := w.Append(tt.threadIdx, tt.seqNr, tt.key, tt.value); !errors.Is(err, tt.want) {
				t.Fatalf("Append returned %v, want %v", err, tt.want)
			}
		})
	}

	// A rejected append must not leave anything behind
	for i := range 2 {
		info, err := os.Stat(filepath.Join(dir, FileName(i, 0)))
		if err != nil {
			t.Fatalf("stat wal file %d: %v", i, err)
		}
		if info.Size() != 0 {
			t.Fatalf("wal file %d is %d bytes after rejected appends, want 0", i, info.Size())
		}
	}
}

func TestAppendAfterClose(t *testing.T) {
	w, err := New(Config{BasePath: t.TempDir(), NThreads: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := w.Append(0, 0, []byte("k"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close returned %v, want %v", err, ErrClosed)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestAppendConcurrent(t *testing.T) {
	dir := t.TempDir()
	const nThreads, entriesPerThread = 8, 500

	w := newTestWAL(t, Config{BasePath: dir, SlotIdx: 1, NThreads: nThreads, FileSizeHint: 1 << 20})

	var wg sync.WaitGroup
	for threadIdx := range nThreads {
		wg.Add(1)
		go func() {
			defer wg.Done()

			// One writer per file: the sequence numbers of a thread are
			// strided so an entry can be traced back to its writer
			for i := range entriesPerThread {
				seqNr := uint64(i*nThreads + threadIdx)
				key := fmt.Appendf(nil, "key-%03d-%05d", threadIdx, i)
				value := bytes.Repeat([]byte{byte('a' + threadIdx)}, 64)

				if err := w.Append(threadIdx, seqNr, key, value); err != nil {
					t.Errorf("Append(%d, %d): %v", threadIdx, seqNr, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	for threadIdx := range nThreads {
		entries := decodeFile(t, filepath.Join(dir, FileName(threadIdx, 1)))
		if len(entries) != entriesPerThread {
			t.Fatalf("file %d holds %d entries, want %d", threadIdx, len(entries), entriesPerThread)
		}

		for i, entry := range entries {
			if want := uint64(i*nThreads + threadIdx); entry.seqNr != want {
				t.Fatalf("file %d entry %d: sequence number is %d, want %d", threadIdx, i, entry.seqNr, want)
			}
			if want := fmt.Appendf(nil, "key-%03d-%05d", threadIdx, i); !bytes.Equal(entry.key, want) {
				t.Fatalf("file %d entry %d: key is %q, want %q", threadIdx, i, entry.key, want)
			}
			if want := bytes.Repeat([]byte{byte('a' + threadIdx)}, 64); !bytes.Equal(entry.value, want) {
				t.Fatalf("file %d entry %d: value is not the one its writer appended", threadIdx, i)
			}
		}
	}
}

func TestReset(t *testing.T) {
	dir := t.TempDir()
	const nThreads = 3

	w := newTestWAL(t, Config{BasePath: dir, NThreads: nThreads, FileSizeHint: 1 << 16})

	for i := range nThreads {
		if err := w.Append(i, uint64(i), []byte("key"), []byte("value")); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	if err := w.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}

	for i := range nThreads {
		info, err := os.Stat(filepath.Join(dir, FileName(i, 0)))
		if err != nil {
			t.Fatalf("stat wal file %d: %v", i, err)
		}
		if info.Size() != 0 {
			t.Fatalf("wal file %d is %d bytes after Reset, want 0", i, info.Size())
		}

		if got, err := w.BytesWritten(i); err != nil || got != 0 {
			t.Fatalf("BytesWritten(%d) is (%d, %v) after Reset, want (0, nil)", i, got, err)
		}
	}

	// The WAL stays usable, and appends restart at offset 0
	if err := w.Append(0, 99, []byte("after"), []byte("reset")); err != nil {
		t.Fatalf("Append after Reset: %v", err)
	}

	entries := decodeFile(t, filepath.Join(dir, FileName(0, 0)))
	if len(entries) != 1 {
		t.Fatalf("file holds %d entries after Reset, want 1", len(entries))
	}
	if entries[0].seqNr != 99 {
		t.Fatalf("entry sequence number is %d, want 99", entries[0].seqNr)
	}
}

func TestResetAfterClose(t *testing.T) {
	w, err := New(Config{BasePath: t.TempDir(), NThreads: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err = w.Reset()
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Reset after Close returned %v, want %v", err, ErrClosed)
	}
}

func TestFileNameLayout(t *testing.T) {
	got := FileName(3, 7)
	if !strings.HasPrefix(got, FilePrefix) {
		t.Fatalf("FileName is %q, which does not start with %q", got, FilePrefix)
	}
	if want := "log.3.7"; got != want {
		t.Fatalf("FileName is %q, want %q", got, want)
	}
}
