package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/qf"
	"hedgedb/go/internal/db/record"
)

func buildFilterTable(t testing.TB, cfg Config, entries []record.Entry, firstSeq uint64) *SST {
	t.Helper()
	table, err := Build(filepath.Join(t.TempDir(), "table.sst"), cfg, func(add func(record.Entry, uint64) error) error {
		for i, entry := range entries {
			if err := add(entry, firstSeq+uint64(i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { table.Release() })
	return table
}

func openFilterTable(t testing.TB, path string, cfg Config) *SST {
	t.Helper()
	table, err := Open(path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { table.Release() })
	return table
}

func filterEntries() []record.Entry {
	return []record.Entry{
		{Key: []byte("a"), Kind: record.KindValue, Value: []byte("first")},
		{Key: []byte("m"), Kind: record.KindTombstone},
		{Key: []byte("z"), Kind: record.KindValue},
	}
}

func TestFilterRoundTrip(t *testing.T) {
	entries := filterEntries()
	cfg := Config{Block: block.BlockCfg{BlockSize: 32}, UseQuotientFilter: true, MaxKeys: 24}
	built := buildFilterTable(t, cfg, entries, 9)
	size, err := qf.Size(cfg.MaxKeys)
	if err != nil {
		t.Fatal(err)
	}
	f := built.footer
	if f.qfSize != int64(size) || f.qfOffset != f.indexOffset+int64(len(built.index.blocks)) {
		t.Fatalf("unexpected section bounds %+v", f)
	}
	path := built.Path()
	info, err := os.Stat(path)
	if err != nil || info.Size() != f.qfOffset+f.qfSize+footerSize {
		t.Fatalf("unexpected file size: %v, %v", info, err)
	}

	on, off := openFilterTable(t, path, cfg), openFilterTable(t, path, Config{})
	var r Reader
	for _, table := range []*SST{built, on, off} {
		enabled := table != off
		if table.filter.Enabled() != enabled {
			t.Fatalf("filter enabled: want %v", enabled)
		}
		key := []byte{0}
		if allocs := testing.AllocsPerRun(100, func() {
			for i, want := range entries {
				copy(key, want.Key)
				got, seq, ok, err := table.Lookup(&r, key)
				if err != nil || !ok || seq != uint64(9+i) || got.Kind != want.Kind || !bytes.Equal(got.Value, want.Value) {
					t.Fatalf("%q: got %+v, %d, %v, %v", key, got, seq, ok, err)
				}
			}
		}); allocs != 0 {
			t.Fatalf("warm lookups allocated %v times", allocs)
		}
	}
	q := NewQuery([]byte("m"))
	for _, table := range []*SST{off, built, on} {
		if _, _, ok, err := table.LookupQuery(&r, &q); !ok || err != nil {
			t.Fatalf("shared query: found %v, err %v", ok, err)
		}
		if q.hashed != (table != off) || q.hashed && q.hash != qf.Hash(q.key) {
			t.Fatalf("unexpected hash state %+v", q)
		}
	}
}

func TestFilterProbe(t *testing.T) {
	built := buildFilterTable(t, Config{Block: block.BlockCfg{BlockSize: 32}, UseQuotientFilter: true, MaxKeys: 3}, filterEntries(), 1)
	table := openFilterTable(t, built.Path(), Config{UseQuotientFilter: true})
	file := &countedFile{tableFile: table.file}
	table.file = file
	var r Reader
	q := NewQuery([]byte("zz"))
	if _, _, ok, err := table.LookupQuery(&r, &q); ok || err != nil || q.hashed || file.reads != 0 {
		t.Fatalf("out-of-range probe: %+v, found %v, err %v, reads %d", q, ok, err, file.reads)
	}

	var negative, positive []byte
	for n := range uint32(1 << 20) {
		key := binary.BigEndian.AppendUint32([]byte("k"), n)
		if table.filter.MayContain(qf.Hash(key)) {
			positive = key
		} else {
			negative = key
		}
		if positive != nil && negative != nil {
			break
		}
	}
	if positive == nil || negative == nil {
		t.Fatal("expected a negative and a false positive")
	}
	if _, _, ok, err := table.Lookup(&r, negative); ok || err != nil || file.reads != 0 || r.index != (block.IndexCursor{}) {
		t.Fatalf("negative: found %v, err %v, reads %d, cursor %+v", ok, err, file.reads, r.index)
	}
	if _, _, ok, err := table.Lookup(&r, positive); ok || err != nil || file.reads != 1 || r.index == (block.IndexCursor{}) {
		t.Fatalf("false positive: found %v, err %v, reads %d, cursor %+v", ok, err, file.reads, r.index)
	}
	it := table.Iterator(negative, nil)
	defer it.Close()
	if !it.Valid() || string(it.KeyRef()) != "m" || it.Kind() != record.KindTombstone {
		t.Fatalf("scan after a negative: %+v, %v", it.KeyRef(), it.Err())
	}
}

func TestFilterMixedTables(t *testing.T) {
	for _, filterNew := range []bool{false, true} {
		entries := filterEntries()
		newer := buildFilterTable(t, Config{UseQuotientFilter: filterNew, MaxKeys: 3}, entries, 11)
		entries[1] = record.Entry{Key: []byte("m"), Kind: record.KindValue, Value: []byte("old")}
		older := buildFilterTable(t, Config{UseQuotientFilter: !filterNew, MaxKeys: 3}, entries, 1)
		for _, enabled := range []bool{true, false} {
			var r Reader
			q := NewQuery([]byte("m"))
			var latest record.Kind
			var maxSeq uint64
			for _, built := range []*SST{newer, older} {
				table := openFilterTable(t, built.Path(), Config{UseQuotientFilter: enabled})
				if table.filter.Enabled() != (enabled && built.filter.Enabled()) {
					t.Fatal("unexpected filter on reopen")
				}
				e, seq, ok, err := table.LookupQuery(&r, &q)
				if !ok || err != nil {
					t.Fatalf("overlapping lookup: found %v, err %v", ok, err)
				}
				if seq > maxSeq {
					latest, maxSeq = e.Kind, seq
				}
			}
			if latest != record.KindTombstone || maxSeq != 12 || q.hashed != enabled {
				t.Fatalf("kind %v at %d, hashed %v", latest, maxSeq, q.hashed)
			}
		}
	}
}

func TestFilterBuildBounds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	cfg := Config{UseQuotientFilter: true}
	if table, err := Build(path, cfg, func(func(record.Entry, uint64) error) error { return nil }); table != nil || err != nil {
		t.Fatalf("empty stream: %v, %v", table, err)
	}
	for _, bound := range []uint64{0, 2, math.MaxUint64} {
		cfg.MaxKeys = bound
		table, err := Build(path, cfg, func(add func(record.Entry, uint64) error) error {
			for i, e := range filterEntries() {
				add(e, uint64(i))
			}
			return nil
		})
		if table != nil || err == nil {
			t.Fatalf("accepted bound %d", cfg.MaxKeys)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed build: stat: %v", err)
		}
	}
}

func TestFilterCorruption(t *testing.T) {
	built := buildFilterTable(t, Config{UseQuotientFilter: true, MaxKeys: 3}, filterEntries(), 1)
	buf, err := os.ReadFile(built.Path())
	if err != nil {
		t.Fatal(err)
	}
	f := built.footer
	end := f.qfOffset + f.qfSize
	check := func(bad []byte, enabled bool, want error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "bad.sst")
		if err := os.WriteFile(path, bad, 0o644); err != nil {
			t.Fatal(err)
		}
		if got, err := Open(path, Config{UseQuotientFilter: enabled}); got != nil || err == nil || want != nil && !errors.Is(err, want) {
			t.Fatalf("open corrupt filter: got %v, %v, want %v", got, err, want)
		}
	}
	short := slices.Concat(buf[:end-1], buf[end:])
	check(short, false, nil)
	check(short, true, nil)
	f.qfSize--
	footerBytes, err := encodeFooter(f, int64(len(short)))
	if err != nil {
		t.Fatal(err)
	}
	check(slices.Concat(buf[:end-1], footerBytes), true, qf.ErrSize)

	buf[end-1] ^= 1
	check(buf, true, qf.ErrCorrupt)
	path := filepath.Join(t.TempDir(), "ignored.sst")
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		t.Fatal(err)
	}
	off := openFilterTable(t, path, Config{})
	if _, _, ok, err := off.Lookup(&Reader{}, []byte("m")); !ok || err != nil || off.filter.Enabled() {
		t.Fatalf("filter disabled: found %v, err %v", ok, err)
	}
	empty, err := qf.NewBuilder(buf[f.qfOffset:end])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := empty.Finish(); err != nil {
		t.Fatal(err)
	}
	check(buf, true, qf.ErrCorrupt)
}
