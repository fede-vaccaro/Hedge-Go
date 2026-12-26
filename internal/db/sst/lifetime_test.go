package sst

import (
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

func lifetimeStream(add func(record.Entry, uint64) error) error {
	for i, entry := range filterEntries() {
		if err := add(entry, uint64(i+1)); err != nil {
			return err
		}
	}
	return nil
}

func checkMemory(t *testing.T, m *MemoryUsage, index, filter int64) {
	t.Helper()
	if i, f := m.IndexBytes(), m.FilterBytes(); i != index || f != filter {
		t.Fatalf("resident bytes (index, filter) = (%d, %d), want (%d, %d)", i, f, index, filter)
	}
}

func checkClosed(t *testing.T, file tableFile) {
	t.Helper()
	if _, err := file.ReadAt(make([]byte, 1), 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("read after cleanup: %v", err)
	}
}

func TestLifetime(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "table.sst")
		cfg := Config{Block: block.BlockCfg{BlockSize: 33}, UseQuotientFilter: enabled, MaxKeys: 3, Memory: new(MemoryUsage)}
		built, err := Build(path, cfg, lifetimeStream)
		if err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(path, cfg)
		if err != nil {
			t.Fatal(err)
		}
		f := built.footer
		index := int64(f.indexBlocks*(f.cfg.BlockSize+int(unsafe.Sizeof(metaIndexEntry{}))) + f.metaIndexKeyBytes)
		filter := f.qfSize
		if enabled != (filter > 0) {
			t.Fatalf("filter enabled=%v, got %d bytes", enabled, filter)
		}
		checkMemory(t, cfg.Memory, 2*index, 2*filter)
		for i, table := range []*SST{built, reopened} {
			file, done := table.file, table.Done()
			if table.Path() != path || table.refs.Load() != 1 {
				t.Fatalf("initial handle %q with %d references", table.Path(), table.refs.Load())
			}
			meta := unsafe.Pointer(unsafe.SliceData(table.index.meta))
			if meta != unsafe.Pointer(unsafe.SliceData(table.indexBytes)) || uintptr(meta)%unsafe.Alignof(metaIndexEntry{}) != 0 ||
				unsafe.Add(meta, uintptr(f.indexBlocks)*unsafe.Sizeof(metaIndexEntry{})) != unsafe.Pointer(unsafe.SliceData(table.index.blocks)) ||
				unsafe.Add(meta, uintptr(index)-uintptr(f.metaIndexKeyBytes)) != unsafe.Pointer(unsafe.SliceData(table.index.keys)) {
				t.Fatal("index storage is misaligned or discontiguous")
			}
			reader := table.Acquire()
			it := table.Iterator(nil, nil)
			if table.refs.Load() != 3 {
				t.Fatalf("reader and iterator: %d references", table.refs.Load())
			}
			if err := table.Release(); err != nil {
				t.Fatal(err)
			}
			if e, seq, ok, err := reader.Lookup(&Reader{}, []byte("a")); err != nil || !ok || seq != 1 || string(e.Value) != "first" {
				t.Fatalf("lookup after owner release: %+v, %d, %v, %v", e, seq, ok, err)
			}
			if err := reader.Release(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
				t.Fatal("cleanup while iterator held a reference")
			default:
			}
			checkMemory(t, cfg.Memory, int64(2-i)*index, int64(2-i)*filter)
			if !it.SeekGE([]byte("m")) || it.Kind() != record.KindTombstone || it.SeqNr() != 2 {
				t.Fatalf("seek after reader release: %q, %v", it.KeyRef(), it.Err())
			}
			if err := it.Close(); err != nil {
				t.Fatal(err)
			}
			if err := it.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			default:
				t.Fatal("missing cleanup signal")
			}
			checkClosed(t, file)
			checkMemory(t, cfg.Memory, int64(1-i)*index, int64(1-i)*filter)
		}
	}
}

type closeCounter struct {
	tableFile
	calls atomic.Int64
}

func (f *closeCounter) Close() error {
	f.calls.Add(1)
	return errors.Join(f.tableFile.Close(), io.ErrClosedPipe)
}

func TestConcurrentRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	cfg := Config{UseQuotientFilter: true, MaxKeys: 3, Memory: new(MemoryUsage)}
	table, err := Build(path, cfg, lifetimeStream)
	if err != nil {
		t.Fatal(err)
	}
	file := &closeCounter{tableFile: table.file}
	table.file = file
	done := table.Done()
	start := make(chan struct{})
	var wg sync.WaitGroup
	var closeErrors atomic.Int64
	for range 64 {
		ref := table.Acquire()
		wg.Go(func() {
			<-start
			if err := ref.Release(); errors.Is(err, io.ErrClosedPipe) {
				closeErrors.Add(1)
			} else if err != nil {
				t.Errorf("release: %v", err)
			}
		})
	}
	if err := table.Release(); err != nil {
		t.Fatal(err)
	}
	close(start)
	wg.Wait()
	select {
	case <-done:
	default:
		t.Fatal("missing cleanup signal after concurrent releases")
	}
	if file.calls.Load() != 1 || closeErrors.Load() != 1 {
		t.Fatalf("%d close calls, %d close errors", file.calls.Load(), closeErrors.Load())
	}
	checkMemory(t, cfg.Memory, 0, 0)
	checkClosed(t, file)
	reopened, err := Open(path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Release(); err != nil {
		t.Fatal(err)
	}
}

func TestReferenceTransitions(t *testing.T) {
	table, err := Build(filepath.Join(t.TempDir(), "table.sst"), Config{}, lifetimeStream)
	if err != nil {
		t.Fatal(err)
	}
	handoff := make(chan *SST, 1)
	handoff <- table
	owner := <-handoff
	if n := owner.refs.Load(); n != 1 {
		t.Fatalf("transfer left %d references", n)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := owner.Acquire().Release(); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("acquire and release: %v allocations", allocs)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	for name, op := range map[string]func(){
		"acquire": func() { owner.Acquire() },
		"release": func() { owner.Release() },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil || owner.refs.Load() != 0 {
					t.Fatalf("invalid %s at zero: %d references", name, owner.refs.Load())
				}
			}()
			op()
		})
	}
}

func TestConstructionFailure(t *testing.T) {
	cfg := Config{UseQuotientFilter: true, MaxKeys: 3, Memory: new(MemoryUsage)}
	path := filepath.Join(t.TempDir(), "table.sst")
	for _, reopen := range []bool{false, true} {
		if reopen {
			table, err := Build(path, cfg, lifetimeStream)
			if err != nil {
				t.Fatal(err)
			}
			if err := table.Release(); err != nil {
				t.Fatal(err)
			}
		}
		for _, fail := range []int{1, 2} {
			s := newSST(cfg.Memory)
			calls := 0
			alloc := func(n int) []byte {
				calls++
				if calls == fail {
					return nil
				}
				return allocBytes(n)
			}
			var table *SST
			var err error
			if reopen {
				table, err = s.open(path, cfg, alloc)
			} else {
				table, err = s.build(path, cfg, lifetimeStream, alloc)
			}
			if err == nil || table != nil || calls != fail {
				t.Fatalf("reopen=%v, failed allocation %d: %v, %v, %d calls", reopen, fail, table, err, calls)
			}
			checkClosed(t, s.file)
			checkMemory(t, cfg.Memory, 0, 0)
			if _, err := os.Stat(path); reopen && err != nil || !reopen && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("reopen=%v: stat: %v", reopen, err)
			}
		}
	}
	buf, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	buf[block.DefaultBlockCfg().BlockSize] ^= 1
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		t.Fatal(err)
	}
	s := newSST(cfg.Memory)
	if table, err := s.open(path, cfg, allocBytes); table != nil || !errors.Is(err, block.ErrChecksumInvalid) {
		t.Fatalf("corrupt index: %v, %v", table, err)
	}
	checkClosed(t, s.file)
	checkMemory(t, cfg.Memory, 0, 0)
}

func TestBuildInvalidatesAdd(t *testing.T) {
	cfg := Config{UseQuotientFilter: true, MaxKeys: 2, Memory: new(MemoryUsage)}
	path := filepath.Join(t.TempDir(), "aborted.sst")
	var saved func(record.Entry, uint64) error
	abort := errors.New("stop stream")
	table, err := Build(path, cfg, func(add func(record.Entry, uint64) error) error {
		saved = add
		if err := add(record.Entry{Key: []byte("a"), Kind: record.KindValue}, 1); err != nil {
			return err
		}
		return abort
	})
	if table != nil || !errors.Is(err, abort) {
		t.Fatalf("aborted build returned %v, %v", table, err)
	}
	checkMemory(t, cfg.Memory, 0, 0)
	if err := saved(record.Entry{Key: []byte("b"), Kind: record.KindTombstone}, 2); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("late add: %v", err)
	}
}

func TestIndexSizeOverflow(t *testing.T) {
	s := newSST(new(MemoryUsage))
	cfg := block.DefaultBlockCfg()
	n := math.MaxInt / cfg.BlockSize
	f := footer{cfg: cfg, indexBlocks: n, metaIndexKeyBytes: n}
	if err := s.allocIndex(f, func(int) []byte {
		t.Fatal("allocated overflowing index")
		return nil
	}); err == nil {
		t.Fatal("accepted overflowing index")
	}
}
