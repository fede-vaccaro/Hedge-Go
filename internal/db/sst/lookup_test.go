package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

type countedFile struct {
	tableFile
	reads, size int
	offset      int64
}

func (f *countedFile) ReadAt(buf []byte, off int64) (int, error) {
	f.reads++
	f.offset, f.size = off, len(buf)
	return f.tableFile.ReadAt(buf, off)
}

func TestLookupReads(t *testing.T) {
	path, built, keys := buildTestTable(t)
	reopened, err := Open(path, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Release()

	var r Reader
	for _, table := range []*SST{built, reopened} {
		file := &countedFile{tableFile: table.file}
		table.file = file
		check := func(key string, id int, wantFound bool) {
			t.Helper()
			file.reads = 0
			entry, seq, found, err := table.Lookup(&r, []byte(key))
			if err != nil || found != wantFound {
				t.Fatalf("%q: found %v, error %v", key, found, err)
			}
			if found && (string(entry.Key) != key || seq != uint64(10-id) || entry.Kind != record.KindTombstone || len(entry.Value) != 0) {
				t.Fatalf("%q: got %+v at sequence %d", key, entry, seq)
			}
			if id < 0 {
				if file.reads != 0 {
					t.Fatalf("%q: %d reads outside key range", key, file.reads)
				}
				return
			}
			if file.reads != 1 || file.size != 26 || file.offset != int64(id*26) {
				t.Fatalf("%q: %d reads, last %d bytes at %d, want one read of block %d", key, file.reads, file.size, file.offset, id)
			}
		}
		for id, key := range keys {
			check(key, id, true)
		}
		check("", -1, false)
		check("an", -1, false)
		check("zoo\x00", -1, false)
		check("b", 0, false)
		check("g", 4, false)
		check("h", 5, false)
		check("z", 6, false)
	}
}

func TestLookupReaderReuse(t *testing.T) {
	_, small, _ := buildTestTable(t)
	rows := []record.Entry{
		{Key: []byte("a"), Kind: record.KindValue},
		{Key: []byte("aa"), Kind: record.KindValue, Value: []byte("one")},
		{Key: []byte("b"), Kind: record.KindTombstone},
		{Key: []byte("bb"), Kind: record.KindValue, Value: bytes.Repeat([]byte{0xff}, 5000)},
		{Key: []byte("c"), Kind: record.KindValue, Value: []byte("end")},
	}
	cfg := Config{Block: block.BlockCfg{BlockSize: 1 << 17, RestartGroupSize: 4}}
	large, err := Build(filepath.Join(t.TempDir(), "large.sst"), cfg, func(add func(record.Entry, uint64) error) error {
		for i, row := range rows {
			if err := add(row, uint64(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer large.Release()
	var r Reader
	miss, hit := []byte("ab"), []byte("fox")
	allocs := testing.AllocsPerRun(100, func() {
		for i, row := range rows {
			got, seq, found, err := large.Lookup(&r, row.Key)
			if err != nil || !found || seq != uint64(i) || got.Kind != row.Kind || !bytes.Equal(got.Value, row.Value) {
				t.Fatalf("%q: got %v bytes, %v, seq %d, found %v, error %v", row.Key, len(got.Value), got.Kind, seq, found, err)
			}
		}
		if _, _, found, err := large.Lookup(&r, miss); err != nil || found {
			t.Fatalf("gap: found %v, error %v", found, err)
		}
		if _, seq, found, err := small.Lookup(&r, hit); err != nil || !found || seq != 6 {
			t.Fatalf("small: seq %d, found %v, error %v", seq, found, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm lookups allocated %v times", allocs)
	}
}

func TestLookupCorruption(t *testing.T) {
	path, table, _ := buildTestTable(t)
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var r Reader
	key := []byte("ant")
	check := func(name string, buf []byte, want error) {
		t.Helper()
		if _, err := file.WriteAt(buf, 0); err != nil {
			t.Fatal(err)
		}
		_, _, found, err := table.Lookup(&r, key)
		if found || err == nil || want != nil && !errors.Is(err, want) {
			t.Fatalf("%s: found %v, error %v, want %v", name, found, err, want)
		}
	}
	enc := block.NewEncoder(table.footer.cfg)
	encoded := func(payload []byte) []byte {
		t.Helper()
		enc.Reset()
		if payload != nil {
			if err := enc.Push(key, payload); err != nil {
				t.Fatal(err)
			}
		}
		if err := enc.Commit(); err != nil {
			t.Fatal(err)
		}
		return enc.Bytes()
	}
	check("wrong type", table.index.indexBlock(0), block.ErrInvalidTrailer)
	check("empty data block", encoded(nil), block.ErrInvalidTrailer)
	check("missing payload", encoded([]byte{}), io.ErrUnexpectedEOF)
	check("short sequence", encoded([]byte{1, 2}), io.ErrUnexpectedEOF)
	seq := binary.BigEndian.AppendUint64(nil, 10)
	check("missing kind", encoded(seq), record.ErrInvalidKind)
	check("invalid kind", encoded(append(seq, 0)), record.ErrInvalidKind)
	check("out of range sequence", encoded(append(binary.BigEndian.AppendUint64(nil, math.MaxUint64), byte(record.KindValue))), nil)
	bad := encoded(append(seq, byte(record.KindValue)))
	bad[1] ^= 1
	check("bad checksum", bad, block.ErrChecksumInvalid)
	if err := file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	check("short read", bad[:len(bad)-1], io.ErrUnexpectedEOF)
}

func TestLookupConcurrent(t *testing.T) {
	_, table, keys := buildTestTable(t)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			var r Reader
			for j := range 100 {
				id := (i + j) % len(keys)
				entry, seq, found, err := table.Lookup(&r, []byte(keys[id]))
				if err != nil || !found || seq != uint64(10-id) || entry.Kind != record.KindTombstone {
					t.Errorf("%s: %+v, seq %d, found %v, error %v", keys[id], entry, seq, found, err)
					return
				}
			}
		})
	}
	wg.Wait()
}
