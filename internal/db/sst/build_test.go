package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

func buildTestTable(t *testing.T) (string, *SST, []string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "table.sst")
	cfg := Config{Block: block.BlockCfg{BlockSize: 26, RestartGroupSize: 2}}
	keys := []string{"ant", "bat", "cat", "dog", "fox", "owl", "yak", "zoo"}
	table, err := Build(path, cfg, func(add func(record.Entry, uint64) error) error {
		for i, k := range keys {
			if err := add(record.Entry{Key: []byte(k), Kind: record.KindTombstone}, uint64(10-i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { table.Release() })
	return path, table, keys
}

func TestBuild(t *testing.T) {
	path, table, keys := buildTestTable(t)
	want := footer{
		cfg: block.BlockCfg{BlockSize: 26, RestartGroupSize: 2}, dataBlocks: 8, indexBlocks: 2, indexOffset: 8 * 26,
		indexedKeys: 8, metaIndexKeyBytes: 4, minSeqNr: 3, maxSeqNr: 10,
		smallest: []byte("ant"), largest: []byte("zoo"),
	}
	buf, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(buf) != 10*26+footerSize {
		t.Fatalf("unexpected file size %d", len(buf))
	}
	f, err := decodeFooter(buf[10*26:], int64(len(buf)))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(f, want) || !reflect.DeepEqual(table.footer, want) {
		t.Fatalf("disk %+v, resident %+v, want %+v", f, table.footer, want)
	}
	if !bytes.Equal(table.index.blocks, buf[f.indexOffset:10*26]) || string(table.index.keys) != "ezoo" {
		t.Fatal("unexpected resident index")
	}

	var cursor block.IndexCursor
	for i, key := range keys {
		id, ok := table.index.findBlockID(&cursor, []byte(key))
		if !ok || id != i {
			t.Fatalf("key %q: got (%d, %v), want block %d", key, id, ok, i)
		}
		data := make([]byte, f.cfg.BlockSize)
		if _, err := table.file.ReadAt(data, int64(id*f.cfg.BlockSize)); err != nil {
			t.Fatal(err)
		}
		payload, err := block.NewBlockDecoder(f.cfg, data).Find([]byte(key))
		if err != nil || len(payload) != 9 || binary.BigEndian.Uint64(payload) != uint64(10-i) || record.Kind(payload[8]) != record.KindTombstone {
			t.Fatalf("key %q: got %x, %v", key, payload, err)
		}
	}
	var separators []string
	for i := range f.indexBlocks {
		decoder := block.NewBlockDecoder(f.cfg, table.index.indexBlock(i))
		all, err := decoder.All()
		if err != nil {
			t.Fatal(err)
		}
		for k := range all {
			separators = append(separators, string(k))
		}
		if err := decoder.Err(); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(separators, []string{"b", "c", "d", "e", "g", "p", "z", "zoo"}) {
		t.Fatalf("unexpected separators %q", separators)
	}
}

func TestBuildEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	table, err := Build(path, Config{}, func(func(record.Entry, uint64) error) error { return nil })
	if table != nil || err != nil {
		t.Fatalf("empty stream returned %v, %v", table, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty stream: stat: %v", err)
	}
}

func TestBuildFailureAndRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	cfg := Config{Block: block.BlockCfg{BlockSize: 24}}
	first := record.Entry{Key: []byte("a"), Kind: record.KindValue}
	second := record.Entry{Key: []byte("b"), Kind: record.KindValue}
	for _, cause := range []error{io.ErrUnexpectedEOF, record.ErrInvalidKind} {
		table, err := Build(path, cfg, func(add func(record.Entry, uint64) error) error {
			if err := add(first, 1); err != nil {
				return err
			}
			if err := add(second, 2); err != nil {
				return err
			}
			if cause == io.ErrUnexpectedEOF {
				return cause
			}
			add(record.Entry{Key: []byte("c")}, 3)
			if err := add(record.Entry{Key: []byte("d"), Kind: record.KindValue}, 4); !errors.Is(err, cause) {
				t.Fatalf("lost first error: %v", err)
			}
			return nil
		})
		if table != nil || !errors.Is(err, cause) {
			t.Fatalf("got %v, %v, want %v", table, err, cause)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed build: stat: %v", err)
		}
	}

	stream := func(add func(record.Entry, uint64) error) error { return add(first, 1) }
	if table, err := Build(path, Config{Block: block.BlockCfg{RestartGroupSize: 3}}, stream); table != nil || !errors.Is(err, block.ErrInvalidRestartGroupSize) {
		t.Fatalf("invalid config: %v, %v", table, err)
	}
	table, err := Build(path, Config{}, stream)
	if err != nil {
		t.Fatal(err)
	}
	defer table.Release()
	if table.footer.cfg != block.DefaultBlockCfg() {
		t.Fatalf("unexpected defaults %+v", table.footer.cfg)
	}
	if table, err := Build(path, Config{}, stream); table != nil || !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing output: %v, %v", table, err)
	}
	if info, err := os.Stat(path); err != nil || info.Size() != 2*4096+footerSize {
		t.Fatalf("existing SST damaged: %v, %v", info, err)
	}
}

func TestBuildPreservesReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	table, err := Build(path, Config{}, func(add func(record.Entry, uint64) error) error {
		if err := add(record.Entry{Key: []byte("a"), Kind: record.KindValue}, 1); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte("replacement"), 0o644); err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	})
	if table != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("interrupted stream: %v, %v", table, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "replacement" {
		t.Fatalf("replacement output: %q, %v", got, err)
	}
}
