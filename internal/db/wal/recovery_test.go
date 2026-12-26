package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"hedgedb/go/internal/db/record"
)

func TestReader(t *testing.T) {
	var wf walFile
	first := slices.Clone(wf.encodeEntry(0, []byte("key"), []byte("value")))
	second := wf.encodeEntry(math.MaxUint64-1, []byte("x"), make([]byte, MaxValueLen))
	check := func(tail []byte, want error) {
		t.Helper()
		r := NewReader(bytes.NewReader(append(first, tail...)))
		e, err := r.Next()
		if err != nil || e.SeqNr != 0 || string(e.Key) != "key" || string(e.Payload) != "value" {
			t.Fatalf("prefix %v %v", e, err)
		}
		e, err = r.Next()
		if !errors.Is(err, want) {
			t.Fatalf("tail length %d: %v, want %v", len(tail), err, want)
		}
		if want == nil {
			if e.SeqNr != math.MaxUint64-1 || len(e.Payload) != MaxValueLen {
				t.Fatal("invalid last entry")
			}
		} else if want != io.EOF && !strings.Contains(err.Error(), fmt.Sprintf("offset %d", len(first))) {
			t.Fatal(err)
		}
	}
	check(second, nil)
	check(nil, io.EOF)
	check(make([]byte, 8192), io.EOF)
	check(append(make([]byte, 16), 1), ErrCorrupt)
	for _, n := range []int{1, 7, 8, 9, 10, 11, 12, len(second) - 1} {
		check(second[:n], io.ErrUnexpectedEOF)
	}
	second[len(second)-1] ^= 1
	check(second, ErrCorrupt)
	second[8] = 0
	check(second, ErrCorrupt)
}

func TestBatchReplay(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{BasePath: dir, NThreads: 3, SlotIdx: 2, Generation: 10}
	a := newTestWAL(t, cfg)
	cfg.Generation++
	cfg.SlotIdx = 0
	b := newTestWAL(t, cfg)
	key := []byte("k")
	v := record.Entry{Key: key, Value: []byte("v"), Kind: record.KindValue}
	del := record.Entry{Key: key, Kind: record.KindTombstone}
	for _, batch := range []struct {
		w       *WAL
		writer  int
		first   uint64
		entries []record.Entry
	}{
		{a, 2, 4, []record.Entry{v, del}},
		{b, 1, 1, []record.Entry{v, v}},
		{a, 2, 0, []record.Entry{v}},
		{a, 0, 3, []record.Entry{del}},
	} {
		if err := batch.w.AppendBatch(batch.writer, batch.first, batch.entries, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.AppendBatch(2, math.MaxUint64-1, []record.Entry{v, v}, false); !errors.Is(err, ErrSeqNrOverflow) {
		t.Fatal(err)
	}
	if err := a.AppendBatch(3, 10, []record.Entry{v}, false); !errors.Is(err, ErrInvalidThreadIdx) {
		t.Fatal(err)
	}
	if err := a.AppendBatch(1, 10, []record.Entry{v, {}}, false); err == nil {
		t.Fatal("bad batch accepted")
	}
	if n, _ := a.BytesWritten(1); n != 0 {
		t.Fatal(n)
	}
	entries := decodeFile(t, a.cfg.path(2))
	if len(entries) != 3 || entries[0].seqNr != 4 || entries[1].seqNr != 5 || entries[2].seqNr != 0 {
		t.Fatal(entries)
	}
	slots, err := Slots(dir)
	if err != nil || !slices.Equal(slots, []Config{a.cfg, b.cfg}) {
		t.Fatal(slots, err)
	}
	var seqs []uint64
	err = Replay(append(b.cfg.Paths(), a.cfg.Paths()...), func(raw Entry) error {
		e, err := record.Decode(raw.Key, raw.Payload)
		if err != nil {
			return err
		}
		if (raw.SeqNr == 3 || raw.SeqNr == 5) != (e.Kind == record.KindTombstone) {
			t.Fatal(raw)
		}
		seqs = append(seqs, raw.SeqNr)
		return nil
	})
	if err != nil || !slices.Equal(seqs, []uint64{0, 1, 2, 3, 4, 5}) {
		t.Fatal(seqs, err)
	}
}

type testWriter struct {
	bytes.Buffer
	writes, syncs int
	short         bool
	syncErr       error
}

func (f *testWriter) Write(b []byte) (int, error) {
	f.writes++
	if f.short {
		b = b[:len(b)-1]
	}
	return f.Buffer.Write(b)
}

func (f *testWriter) Sync() error            { f.syncs++; return f.syncErr }
func (f *testWriter) Truncate(n int64) error { f.Buffer.Truncate(int(n)); return nil }

func TestWriteThresholdAndRollback(t *testing.T) {
	var f testWriter
	var wf walFile
	e := record.Entry{Key: []byte("k"), Kind: record.KindValue}
	batch := []record.Entry{e, e, e}
	cfg := Config{SyncInterval: 80}
	for i, want := range []int{0, 1, 1, 2, 3, 4} {
		if err := wf.appendBatch(&f, uint64(i*3), batch, cfg, i == 5); err != nil || f.syncs != want || f.writes != i+1 {
			t.Fatal(i, f.syncs, f.writes, err)
		}
	}
	size := f.Len()
	f.short = true
	if err := wf.appendBatch(&f, 18, batch, cfg, false); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
	f.short = false
	f.syncErr = errors.New("sync failed")
	cfg.SyncInterval = 1
	if err := wf.appendBatch(&f, 18, batch, cfg, false); !errors.Is(err, f.syncErr) {
		t.Fatal(err)
	}
	if f.Len() != size || wf.bytesWritten != uint64(size) {
		t.Fatal(f.Len(), wf.bytesWritten)
	}
}

func TestSyncAll(t *testing.T) {
	w := newTestWAL(t, Config{BasePath: t.TempDir(), NThreads: 3})
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	for i := range w.files {
		if err := w.files[i].f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	err := w.Sync()
	if !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	for i := range w.files {
		if !strings.Contains(err.Error(), fmt.Sprintf("wal file %d", i)) {
			t.Fatal(err)
		}
	}
}
