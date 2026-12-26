package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

func TestDataWriter(t *testing.T) {
	cfg := block.BlockCfg{BlockSize: 64, RestartGroupSize: 4}
	rows := []struct {
		key, value string
		kind       record.Kind
		seqNr      uint64
	}{
		{"ash", "", record.KindValue, 42},
		{"bee", "", record.KindTombstone, math.MaxUint64},
		{"fox", "12345678", record.KindValue, 0x0102030405060708},
		{"owl", "01234567890123456789012345678901234567", record.KindValue, 0},
		{"yak", "tail", record.KindValue, 3},
	}
	var dst bytes.Buffer
	w := newDataWriter(cfg, &dst)
	var key, value []byte
	for _, row := range rows {
		key = append(key[:0], row.key...)
		value = append(value[:0], row.value...)
		if err := w.add(record.Entry{Key: key, Kind: row.kind, Value: value}, row.seqNr); err != nil {
			t.Fatal(err)
		}
		clear(key)
		clear(value)
	}
	if dst.Len() != 2*cfg.BlockSize {
		t.Fatalf("wrote %d bytes before finish", dst.Len())
	}
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	f := w.footer
	if f.dataBlocks != 3 || dst.Len() != 3*cfg.BlockSize || f.indexedKeys != uint64(len(rows)) ||
		f.minSeqNr != 0 || f.maxSeqNr != math.MaxUint64 || string(f.smallest) != "ash" || string(f.largest) != "yak" {
		t.Fatalf("unexpected footer %+v, data bytes %d", f, dst.Len())
	}
	if err := f.validate(int64(dst.Len() + len(w.index.blocks) + footerSize)); err != nil {
		t.Fatal(err)
	}
	i := 0
	for b, count := range []int{3, 1, 1} {
		d := block.NewBlockDecoder(cfg, dst.Next(cfg.BlockSize))
		all, err := d.All()
		if err != nil {
			t.Fatal(err)
		}
		start := i
		for k, v := range all {
			row := rows[i]
			if string(k) != row.key || len(v) < 9 || binary.BigEndian.Uint64(v) != row.seqNr ||
				record.Kind(v[8]) != row.kind || string(v[9:]) != row.value {
				t.Fatalf("block %d row %d: got %q %x, want %+v", b, i, k, v, row)
			}
			i++
		}
		if d.Err() != nil || i-start != count {
			t.Fatalf("block %d: got %d entries, %v, want %d", b, i-start, d.Err(), count)
		}
	}
}

func TestDataWriterEmpty(t *testing.T) {
	var dst bytes.Buffer
	w := newDataWriter(block.DefaultBlockCfg(), &dst)
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	if dst.Len() != 0 || len(w.index.blocks) != 0 || w.footer.indexedKeys != 0 {
		t.Fatal("empty stream emitted data or index blocks")
	}
}

func TestDataWriterExactFill(t *testing.T) {
	cfg := block.DefaultBlockCfg()
	var dst bytes.Buffer
	w := newDataWriter(cfg, &dst)
	e := record.Entry{Key: []byte("a"), Kind: record.KindValue, Value: bytes.Repeat([]byte{7}, 4071)}
	if err := w.add(e, 1); err != nil {
		t.Fatal(err)
	}
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	if dst.Len() != cfg.BlockSize || w.footer.dataBlocks != 1 || w.footer.minSeqNr != 1 || w.footer.maxSeqNr != 1 {
		t.Fatalf("got %d data bytes, footer %+v", dst.Len(), w.footer)
	}
	got, err := block.NewBlockDecoder(cfg, dst.Bytes()).Find(e.Key)
	if err != nil || !bytes.Equal(got, e.AppendPayload(binary.BigEndian.AppendUint64(nil, 1))) {
		t.Fatalf("exact fill: got %d bytes, %v", len(got), err)
	}
}

func TestDataWriterInvalidEntry(t *testing.T) {
	cfg := block.BlockCfg{BlockSize: 64, RestartGroupSize: 4}
	for _, tc := range []struct {
		key  string
		kind record.Kind
		size int
		want error
	}{
		{"", record.KindValue, 0, block.ErrInvalidKeyLen},
		{"c", 0, 0, record.ErrInvalidKind},
		{"c", record.KindTombstone, 1, record.ErrTombstoneValue},
		{"c", record.KindValue, 41, record.ErrTooLarge},
		{"b", record.KindValue, 0, nil},
		{"a", record.KindValue, 0, nil},
	} {
		var dst bytes.Buffer
		w := newDataWriter(cfg, &dst)
		if err := w.add(record.Entry{Key: []byte("b"), Kind: record.KindValue}, 1); err != nil {
			t.Fatal(err)
		}
		e := record.Entry{Key: []byte(tc.key), Kind: tc.kind, Value: make([]byte, tc.size)}
		if err := w.add(e, 2); err == nil || tc.want != nil && !errors.Is(err, tc.want) {
			t.Fatalf("%+v: %v", tc, err)
		}
		if dst.Len() != 0 || w.footer.indexedKeys != 1 {
			t.Fatal("invalid input emitted a block or advanced the count")
		}
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write(p []byte) (int, error) {
	return len(p) - 1, w.err
}

func TestDataWriterWriteErrors(t *testing.T) {
	cfg := block.BlockCfg{BlockSize: 24, RestartGroupSize: 4}
	for _, cause := range []error{nil, io.ErrClosedPipe} {
		want := cause
		if want == nil {
			want = io.ErrShortWrite
		}
		for _, tail := range []bool{false, true} {
			w := newDataWriter(cfg, failingWriter{cause})
			if err := w.add(record.Entry{Key: []byte("a"), Kind: record.KindValue}, 1); err != nil {
				t.Fatal(err)
			}
			var err error
			if tail {
				err = w.finish()
			} else {
				err = w.add(record.Entry{Key: []byte("b"), Kind: record.KindValue}, 2)
			}
			if !errors.Is(err, want) || w.footer.dataBlocks != 0 || w.footer.indexedKeys != 1 {
				t.Fatalf("tail=%v: got %v, footer %+v", tail, err, w.footer)
			}
		}
	}
}
