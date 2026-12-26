package memtable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"hedgedb/go/internal/db/record"
	"hedgedb/go/internal/db/wal"
)

func openOwner(t *testing.T, cfg OwnerConfig) *Owner {
	t.Helper()
	o, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := o.Close(); err != nil {
			t.Error(err)
		}
	})
	return o
}

func checkOwner(t *testing.T, o *Owner, key, value string, kind Kind) {
	t.Helper()
	v, err := o.Pin()
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	got, k, found := v.Get([]byte(key))
	if found != (kind != 0) || k != kind || string(got) != value {
		t.Fatalf("%q: %q %v %v", key, got, k, found)
	}
}

func TestOwnerFileSizeHint(t *testing.T) {
	for _, tc := range []struct {
		budget, hint, want int64
	}{
		{0, 0, 0},
		{3<<16 + 1, 0, 1 << 16},
		{3 << 16, 4096, 4096},
	} {
		o := openOwner(t, OwnerConfig{Writers: 3, WALDir: t.TempDir(), Budget: tc.budget, FileSizeHint: tc.hint})
		if got := o.active.slot.FileSizeHint; got != tc.want {
			t.Fatalf("budget %d, hint %d: got %d, want %d", tc.budget, tc.hint, got, tc.want)
		}
	}
}

func TestOwnerValidateAndCopy(t *testing.T) {
	o := openOwner(t, OwnerConfig{Writers: 3, WALDir: t.TempDir(), MaxSeqNr: 100})
	key, value := []byte("key"), []byte("value")
	if err := o.Put(t.Context(), key, make([]byte, 4096), KindValue, false); err != record.ErrTooLarge {
		t.Fatal(err)
	}
	if err := o.Put(t.Context(), key, nil, 0, false); err != ErrInvalidKind {
		t.Fatal(err)
	}
	for _, path := range o.active.slot.Paths() {
		info, err := os.Stat(path)
		if err != nil || info.Size() != 0 {
			t.Fatal(info, err)
		}
	}
	if err := o.Put(t.Context(), key, value, KindValue, true); err != nil {
		t.Fatal(err)
	}
	clear(key)
	clear(value)
	checkOwner(t, o, "key", "value", KindValue)
	if o.seq.last.Load() != 101 {
		t.Fatal(o.seq.last.Load())
	}
	if err := o.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := o.active.log.Close(); err != nil {
		t.Fatal(err)
	}
	if err := o.Put(t.Context(), []byte("key"), nil, KindTombstone, false); !errors.Is(err, wal.ErrClosed) {
		t.Fatal(err)
	}
	checkOwner(t, o, "key", "value", KindValue)
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	if err := o.Put(t.Context(), key, nil, KindValue, false); err != ErrClosed {
		t.Fatal(err)
	}
}

type pausedLog struct {
	batchLog
	started, release chan struct{}
}

func (l *pausedLog) AppendBatch(i int, first uint64, entries []record.Entry, syncWrite bool) error {
	if first == 1 {
		close(l.started)
		<-l.release
	}
	return l.batchLog.AppendBatch(i, first, entries, syncWrite)
}

func enqueue(w *writers, i int, key, value string, kind Kind) chan error {
	r := request{entry: record.Entry{Key: []byte(key), Value: []byte(value), Kind: kind}, done: make(chan error, 1)}
	w.queues[i] <- r
	return r.done
}

func TestPutCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOwner(t, OwnerConfig{Writers: 1, QueueSize: 1, WALDir: t.TempDir()})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := o.Put(ctx, []byte("canceled"), nil, KindValue, false); err != context.Canceled {
			t.Fatal(err)
		}

		log := &pausedLog{o.active.log, make(chan struct{}), make(chan struct{})}
		o.active.log = log
		ctx, cancel = context.WithCancel(t.Context())
		defer cancel()
		results := make(chan error, 2)
		go func() { results <- o.Put(ctx, []byte("writing"), nil, KindValue, true) }()
		<-log.started
		go func() { results <- o.Put(ctx, []byte("queued"), nil, KindValue, false) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if len(results) != 0 {
			t.Error("accepted write returned before completion")
		}
		wait, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		if err := o.Put(wait, []byte("blocked"), nil, KindValue, false); err != context.DeadlineExceeded {
			t.Errorf("blocked put returned %v", err)
		}
		close(log.release)
		for range 2 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if o.seq.last.Load() != 2 || o.active.table.Len() != 2 {
			t.Fatal("canceled write reached the worker")
		}
		checkOwner(t, o, "writing", "", KindValue)
		checkOwner(t, o, "queued", "", KindValue)
	})
}

func TestReverseCompletionAndRecovery(t *testing.T) {
	cfg := OwnerConfig{Writers: 3, WALDir: t.TempDir()}
	o := openOwner(t, cfg)
	l := &pausedLog{o.active.log, make(chan struct{}), make(chan struct{})}
	o.active.log = l
	first := enqueue(o.writers, 0, "same", "old", KindValue)
	<-l.started
	second := enqueue(o.writers, 1, "same", "new", KindValue)
	if err := <-second; err != nil {
		t.Error(err)
	}
	third := enqueue(o.writers, 2, "same", "", KindTombstone)
	if err := <-third; err != nil {
		t.Error(err)
	}
	close(l.release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	for i, s := range o.active.table.arena.shards[:3] {
		if s.cur.Load() == nil {
			t.Fatal("unused shard", i)
		}
	}
	checkOwner(t, o, "same", "", KindTombstone)
	slot := o.active.slot
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Writers = 1
	o = openOwner(t, cfg)
	checkOwner(t, o, "same", "", KindTombstone)
	if o.sealed[0].table.Len() != 3 || o.active.table.Len() != 0 {
		t.Fatal("unexpected replay count")
	}
	var seqs []uint64
	if err := wal.Replay(slot.Paths(), func(e wal.Entry) error { seqs = append(seqs, e.SeqNr); return nil }); err != nil || !slices.Equal(seqs, []uint64{1, 2, 3}) {
		t.Fatal(seqs, err)
	}
	if err := o.Put(t.Context(), []byte("same"), nil, KindValue, false); err != nil {
		t.Fatal(err)
	}
	it := o.active.table.Iterator()
	if it.SeqNr() != 4 {
		t.Fatal(it.SeqNr())
	}
	checkOwner(t, o, "same", "", KindValue)
}

func TestStripedRotation(t *testing.T) {
	o := openOwner(t, OwnerConfig{Writers: 3, WALDir: t.TempDir()})
	old := o.active
	log := &pausedLog{old.log, make(chan struct{}), make(chan struct{})}
	old.log = log
	release := sync.OnceFunc(func() { close(log.release) })
	defer release()

	first := enqueue(o.writers, 2, "a", "1", KindValue)
	<-log.started
	if err := <-enqueue(o.writers, 0, "b", "2", KindValue); err != nil {
		t.Fatal(err)
	}
	rotated := make(chan error, 1)
	go func() { rotated <- o.Rotate() }()
	for o.stripes[0].TryLock() {
		o.stripes[0].Unlock()
		select {
		case <-rotated:
			t.Fatal("rotation passed a stalled writer")
		default:
			runtime.Gosched()
		}
	}
	checkOwner(t, o, "b", "2", KindValue)
	next := enqueue(o.writers, 0, "c", "3", KindValue)
	release()
	for _, done := range []chan error{first, rotated, next} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if len(o.sealed) != 1 || o.sealed[0] != old || old.table.Len() != 2 {
		t.Fatal("rotation lost an admitted write")
	}
	it := o.active.table.Iterator()
	if !it.Valid() || string(it.KeyRef()) != "c" || it.SeqNr() != 3 {
		t.Fatal("queued write missed the new generation")
	}
}

func TestRotateWithQueuedBatches(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		testQueuedRotation(t, 0, []int64{1, 1, 1})
	})
	t.Run("batched", func(t *testing.T) {
		testQueuedRotation(t, 2, []int64{1, 2})
	})
}

func testQueuedRotation(t *testing.T, batchSize int, want []int64) {
	o := openOwner(t, OwnerConfig{Writers: 2, WALDir: t.TempDir(), Budget: 1, BatchSize: batchSize})
	old := o.active
	l := &pausedLog{old.log, make(chan struct{}), make(chan struct{})}
	old.log = l
	first := enqueue(o.writers, 0, "a", "1", KindValue)
	<-l.started
	b := enqueue(o.writers, 0, "b", "2", KindValue)
	c := enqueue(o.writers, 0, "c", "3", KindValue)
	close(l.release)
	for _, done := range []chan error{first, b, c} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if len(o.sealed) != len(want) || o.sealed[0] != old {
		t.Fatal("batch straddled swap")
	}
	for i, g := range o.sealed {
		if got := g.table.Len(); got != want[i] {
			t.Fatalf("generation %d has %d records, want %d", i, got, want[i])
		}
		it := g.table.Iterator()
		if it.SeqNr() != uint64(i+1) {
			t.Fatal(i, it.SeqNr())
		}
	}
	if err := o.Put(t.Context(), []byte("a"), nil, KindTombstone, false); err != nil {
		t.Fatal(err)
	}
	checkOwner(t, o, "a", "", KindTombstone)
	if v, _, _ := old.table.Get([]byte("a")); string(v) != "1" || old.table.Len() != 1 {
		t.Fatal("sealed table changed")
	}
}

func TestPrepareFailure(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/log.0.1.2"
	if err := os.Mkdir(path, 0755); err != nil {
		t.Fatal(err)
	}
	o := openOwner(t, OwnerConfig{Writers: 1, WALDir: dir})
	if err := o.Put(t.Context(), []byte("x"), nil, KindValue, false); err != nil {
		t.Fatal(err)
	}
	if err := o.Rotate(); err == nil {
		t.Fatal("prepared a directory as a wal file")
	}
	if err := o.Put(t.Context(), []byte("y"), nil, KindValue, false); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := wal.Replay(o.active.slot.Paths(), func(wal.Entry) error { count++; return nil }); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

func TestPinAndRetire(t *testing.T) {
	cfg := OwnerConfig{Writers: 2, WALDir: t.TempDir(), Budget: 1}
	o := openOwner(t, cfg)
	if err := o.Put(t.Context(), []byte("a"), []byte("v"), KindValue, false); err != nil {
		t.Fatal(err)
	}
	v, err := o.Pin()
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	old := o.sealed[0]
	val, _, ok := v.Get([]byte("a"))
	if err := o.Put(t.Context(), []byte("a"), nil, KindTombstone, false); err != nil {
		t.Fatal(err)
	}
	checkOwner(t, o, "a", "", KindTombstone)
	if err := o.Acknowledge(2); err != ErrNotSealed {
		t.Fatal(err)
	}
	if err := o.Acknowledge(1); err != nil {
		t.Fatal(err)
	}
	if !ok || string(val) != "v" || old.table.Size() == 0 {
		t.Fatal("released pinned table")
	}
	v.Close()
	if old.table.Size() != 0 {
		t.Fatal("arena still allocated")
	}
	for _, p := range old.slot.Paths() {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatal(p, err)
		}
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	o = openOwner(t, cfg)
	checkOwner(t, o, "a", "", KindTombstone)
	for i := range 3 {
		if err := o.Put(t.Context(), []byte("b"), testValue(i), KindValue, false); err != nil {
			t.Fatal(err)
		}
	}
	last := o.sealed[len(o.sealed)-1]
	if last.slot.SlotIdx != old.slot.SlotIdx || last.slot.Generation <= old.slot.Generation {
		t.Fatal(last.slot, old.slot)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	o = openOwner(t, cfg)
	checkOwner(t, o, "b", "value-2", KindValue)
	checkOwner(t, o, "a", "", KindTombstone)
}

func TestFlushRetry(t *testing.T) {
	o := openOwner(t, OwnerConfig{Writers: 3, WALDir: t.TempDir()})
	want := map[string]record.Entry{}
	for i := range 300 {
		e := record.Entry{Key: testKey(i % 73), Value: testValue(i), Kind: KindValue}
		if i%5 == 0 {
			e.Kind = KindTombstone
			e.Value = nil
		}
		if err := o.Put(t.Context(), e.Key, e.Value, e.Kind, false); err != nil {
			t.Fatal(err)
		}
		want[string(e.Key)] = e
	}
	if err := o.Rotate(); err != nil {
		t.Fatal(err)
	}
	c, err := o.FlushCursor()
	if err != nil {
		t.Fatal(err)
	}
	id := c.Generation()
	c.Next()
	c.Close()
	for _, p := range o.sealed[0].slot.Paths() {
		if _, err := os.Stat(p); err != nil {
			t.Fatal(err)
		}
	}
	c, err = o.FlushCursor()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Generation() != id {
		t.Fatal("generation changed")
	}
	var prev []byte
	for ; c.Valid(); c.Next() {
		key := c.KeyRef()
		e, ok := want[string(key)]
		if !ok || bytes.Compare(prev, key) >= 0 || c.Kind() != e.Kind || !bytes.Equal(c.ValueRef(), e.Value) {
			t.Fatalf("bad entry %x", key)
		}
		delete(want, string(key))
		prev = key
	}
	if len(want) != 0 || c.Next() {
		t.Fatal(len(want))
	}
	if err := o.Acknowledge(id); err != nil {
		t.Fatal(err)
	}
	if _, err := o.FlushCursor(); err != ErrNotSealed {
		t.Fatal(err)
	}
}

func TestConcurrentRotation(t *testing.T) {
	o := openOwner(t, OwnerConfig{Writers: 3, QueueSize: 2, Table: Config{ChunkSize: 1024}, Budget: 4096})
	const producers = 12
	const n = 100
	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range n {
				if err := o.Put(t.Context(), []byte("same"), fmt.Appendf(nil, "%d-%d", p, i), KindValue, false); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if err := o.Rotate(); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var count uint64
	for _, g := range o.sealed {
		next := count + uint64(g.table.Len())
		for it := g.table.Iterator(); it.Valid(); it.Next() {
			v := string(it.ValueRef())
			if seen[v] || it.SeqNr() != next {
				t.Fatal(v, it.SeqNr(), next)
			}
			seen[v] = true
			count++
			next--
		}
	}
	if count != producers*n {
		t.Fatal(count)
	}
}

func TestRecoverTornTail(t *testing.T) {
	cfg := OwnerConfig{Writers: 1, WALDir: t.TempDir()}
	o := openOwner(t, cfg)
	for _, s := range []string{"old", "new"} {
		if err := o.Put(t.Context(), []byte("k"), []byte(s), KindValue, true); err != nil {
			t.Fatal(err)
		}
	}
	path := o.active.slot.Paths()[0]
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	if bad, err := Open(cfg); !errors.Is(err, wal.ErrCorrupt) {
		if bad != nil {
			bad.Close()
		}
		t.Fatalf("corrupt checksum: %v", err)
	}
	if err := os.Truncate(path, int64(len(data)-1)); err != nil {
		t.Fatal(err)
	}
	o = openOwner(t, cfg)
	checkOwner(t, o, "k", "old", KindValue)
	if err := o.Put(t.Context(), []byte("k"), nil, KindTombstone, true); err != nil {
		t.Fatal(err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	o = openOwner(t, cfg)
	checkOwner(t, o, "k", "", KindTombstone)
}

func TestPinnedAcrossClose(t *testing.T) {
	o := openOwner(t, OwnerConfig{Writers: 1})
	if err := o.Put(t.Context(), []byte("a"), []byte("v"), KindValue, false); err != nil {
		t.Fatal(err)
	}
	v, err := o.Pin()
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if err := o.Rotate(); err != nil {
		t.Fatal(err)
	}
	c, err := o.FlushCursor()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	if got, _, ok := v.Get([]byte("a")); !ok || string(got) != "v" {
		t.Fatal("closed pinned table")
	}
	v.Close()
	if !c.Valid() || string(c.ValueRef()) != "v" {
		t.Fatal("closed pinned cursor")
	}
}

func TestOwnerConfiguredBlockSize(t *testing.T) {
	cfg := OwnerConfig{Writers: 1, WALDir: t.TempDir()}
	cfg.Block.BlockSize = 2048
	o := openOwner(t, cfg)
	key := []byte("key")
	if err := o.Put(t.Context(), key, make([]byte, 3072), KindValue, true); err != record.ErrTooLarge || o.seq.last.Load() != 0 {
		t.Fatalf("oversized write: %v, sequence %d", err, o.seq.last.Load())
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}

	cfg.Block.BlockSize = 8192
	value := bytes.Repeat([]byte("v"), 5120)
	o = openOwner(t, cfg)
	if err := o.Put(t.Context(), key, value, KindValue, true); err != nil {
		t.Fatal(err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}

	small := cfg
	small.Block.BlockSize = 2048
	if reopened, err := Open(small); !errors.Is(err, record.ErrTooLarge) {
		if reopened != nil {
			reopened.Close()
		}
		t.Fatalf("replayed large entry into small block: %v", err)
	}
	o = openOwner(t, cfg)
	checkOwner(t, o, string(key), string(value), KindValue)
}
