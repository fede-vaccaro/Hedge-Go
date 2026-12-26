package sst

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

func TestIteratorBounds(t *testing.T) {
	path, built, keys := buildTestTable(t)
	reopened, err := Open(path, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Release()

	bounds := [][]byte{nil, {}, []byte("a"), []byte("b"), []byte("e"), []byte("fox\x00"), []byte("g"), []byte("h"), []byte("z"), []byte("zoo\x00")}
	for _, key := range keys {
		bounds = append(bounds, []byte(key))
	}
	for _, table := range []*SST{built, reopened} {
		for _, lower := range bounds {
			for _, upper := range bounds {
				lo, _ := slices.BinarySearch(keys, string(lower))
				hi := len(keys)
				if upper != nil {
					hi, _ = slices.BinarySearch(keys, string(upper))
				}
				want := keys[lo:max(lo, hi)]
				it := table.Iterator(lower, upper)
				var got []string
				for ; it.Valid(); it.Next() {
					got = append(got, string(it.KeyRef()))
				}
				if !slices.Equal(got, want) || it.Next() || it.Err() != nil {
					t.Fatalf("[%q, %q): got %q, %v, want %q", lower, upper, got, it.Err(), want)
				}
				it.Close()
			}
		}
	}
}

func TestIteratorSeek(t *testing.T) {
	rows := make([]record.Entry, 1000)
	for i := range rows {
		row := record.Entry{Key: fmt.Appendf(nil, "key%04d", 2*i), Kind: record.KindValue}
		switch i % 3 {
		case 0:
			row.Kind = record.KindTombstone
		case 1:
			row.Value = fmt.Appendf(nil, "value%d", i)
		}
		rows[i] = row
	}
	cfg := Config{Block: block.BlockCfg{BlockSize: 128, RestartGroupSize: 4}}
	table, err := Build(filepath.Join(t.TempDir(), "scan.sst"), cfg, func(add func(record.Entry, uint64) error) error {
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
	defer table.Release()
	if table.footer.indexBlocks < 2 {
		t.Fatal("expected multiple index blocks")
	}
	lower, upper := slices.Clone(rows[1].Key), slices.Clone(rows[999].Key)
	it := table.Iterator(lower, upper)
	defer it.Close()
	clear(lower)
	clear(upper)
	check := func(i int) {
		t.Helper()
		row := rows[i]
		if !it.Valid() || !bytes.Equal(it.KeyRef(), row.Key) || !bytes.Equal(it.ValueRef(), row.Value) || it.Kind() != row.Kind || it.SeqNr() != uint64(i) {
			t.Fatalf("row %d: got %q %q %v seq %d, error %v, want %+v", i, it.KeyRef(), it.ValueRef(), it.Kind(), it.SeqNr(), it.Err(), row)
		}
	}
	for i := 1; i < 999; i++ {
		check(i)
		it.Next()
	}
	if it.Valid() || it.Err() != nil {
		t.Fatalf("expected clean exhaustion, got %q, %v", it.KeyRef(), it.Err())
	}
	for _, i := range []int{998, 2, 4, 17, 319, 1} {
		if !it.SeekGE(fmt.Appendf(nil, "key%04d", 2*i-1)) {
			t.Fatalf("gap before row %d: %v", i, it.Err())
		}
		check(i)
		if !it.SeekGE(it.KeyRef()) {
			t.Fatalf("borrowed key at row %d: %v", i, it.Err())
		}
		check(i)
	}
	if it.SeekGE(rows[999].Key) || !it.SeekGE(nil) {
		t.Fatalf("reseek: %v", it.Err())
	}
	check(1)
	it.Close()
	if it.Valid() || it.Next() || it.SeekGE(nil) || it.Err() != nil {
		t.Fatal("closed iterator was usable or reported an error")
	}
}

func TestIteratorReads(t *testing.T) {
	_, table, _ := buildTestTable(t)
	file := &countedFile{tableFile: table.file}
	table.file = file
	for _, tc := range []struct {
		lower, upper string
		reads        int
	}{
		{"", "ant", 0}, {"zoo\x00", "zzz", 0}, {"dog", "dog", 0},
		{"ant", "e", 4}, {"e", "g", 2}, {"fox\x00", "g", 1}, {"g", "p", 2}, {"h", "p", 1},
	} {
		file.reads = 0
		it := table.Iterator([]byte(tc.lower), []byte(tc.upper))
		for it.Next() {
		}
		it.Close()
		if it.Err() != nil || file.reads != tc.reads {
			t.Fatalf("[%q, %q): %d reads, %v, want %d", tc.lower, tc.upper, file.reads, it.Err(), tc.reads)
		}
	}
}

func TestIteratorCorruption(t *testing.T) {
	path, table, _ := buildTestTable(t)
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	enc := block.NewEncoder(table.footer.cfg)
	if err := enc.Push([]byte("bat"), make([]byte, 9)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Commit(); err != nil {
		t.Fatal(err)
	}
	check := func(want error) {
		t.Helper()
		it := table.Iterator(nil, nil)
		if !it.Valid() || it.Next() || it.Valid() || it.SeekGE(nil) || !errors.Is(it.Err(), want) {
			t.Fatalf("advancing: got %q, %v, want %v", it.KeyRef(), it.Err(), want)
		}
		it.Close()
		it = table.Iterator([]byte("b"), nil)
		defer it.Close()
		if it.Valid() || !errors.Is(it.Err(), want) {
			t.Fatalf("seeking: got %q, %v, want %v", it.KeyRef(), it.Err(), want)
		}
	}
	if _, err := file.WriteAt(enc.Bytes(), table.blockOffset(1)); err != nil {
		t.Fatal(err)
	}
	check(record.ErrInvalidKind)
	if _, err := file.WriteAt([]byte{0}, table.blockOffset(1)); err != nil {
		t.Fatal(err)
	}
	check(block.ErrChecksumInvalid)
	if err := file.Truncate(table.blockOffset(2) - 1); err != nil {
		t.Fatal(err)
	}
	check(io.ErrUnexpectedEOF)
}
