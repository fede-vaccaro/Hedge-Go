package memtable

import (
	"context"
	"errors"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"hedgedb/go/internal/db/record"
	"hedgedb/go/internal/db/wal"
)

func TestSequence(t *testing.T) {
	var s sequence
	s.last.Store(91)
	starts := make([]uint64, 1000)
	var wg sync.WaitGroup
	for i := range starts {
		wg.Go(func() {
			first, err := s.reserve(7)
			if err != nil {
				t.Error(err)
			}
			starts[i] = first
		})
	}
	wg.Wait()
	slices.Sort(starts)
	for i, first := range starts {
		if first != 92+uint64(i)*7 {
			t.Fatal(i, first)
		}
	}
	s.last.Store(math.MaxUint64 - 3)
	if _, err := s.reserve(3); !errors.Is(err, wal.ErrSeqNrOverflow) {
		t.Fatal(err)
	}
	if start, err := s.reserve(2); err != nil || start != math.MaxUint64-2 {
		t.Fatal(start, err)
	}
}

func TestWriterBatches(t *testing.T) {
	q := make(chan request, 8)
	done := make(chan error, 16)
	for i := range 8 {
		q <- request{record.Entry{Key: []byte{byte(i)}}, i == 4, done}
	}
	close(q)
	var got []byte
	var sizes []int
	runWriter(2, q, 3, func(writer int, entries []record.Entry, syncWrite bool) error {
		if writer != 2 || syncWrite != (len(sizes) == 1) {
			t.Fatal(writer, syncWrite)
		}
		sizes = append(sizes, len(entries))
		for _, e := range entries {
			got = append(got, e.Key...)
		}
		return nil
	})
	if len(done) != 8 || !slices.Equal(sizes, []int{3, 3, 2}) || !slices.Equal(got, []byte{0, 1, 2, 3, 4, 5, 6, 7}) {
		t.Fatal(len(done), sizes, got)
	}
}

func TestQueueFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := writers{
			queues:   []chan request{make(chan request, 1), make(chan request, 1)},
			dispatch: make([]dispatchStripe, 2),
			stop:     make(chan struct{}),
		}
		hint := 0
		send := func(v byte, want bool) {
			r := request{entry: record.Entry{Key: []byte{v}}}
			if fallback, err := w.send(t.Context(), r, &hint); err != nil || fallback != want {
				t.Errorf("fallback %v: %v", fallback, err)
			}
		}
		send(1, false)
		send(2, true)
		if hint != 1 {
			t.Fatal(hint)
		}
		ctx, cancel := context.WithCancel(t.Context())
		canceled := make(chan error, 1)
		go func() {
			idx := hint
			_, err := w.send(ctx, request{}, &idx)
			canceled <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-canceled; err != context.Canceled {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { send(3, true); close(done) }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("sent into full queues")
		default:
		}
		if (<-w.queues[0]).entry.Key[0] != 1 {
			t.Fatal("preferred")
		}
		<-done
		if hint != 0 || (<-w.queues[0]).entry.Key[0] != 3 || (<-w.queues[1]).entry.Key[0] != 2 {
			t.Fatal("fallback")
		}
		send(4, false)
		send(5, true)
		results := make(chan error, len(w.queues))
		for i := range w.queues {
			go func() {
				_, err := w.send(t.Context(), request{}, &i)
				results <- err
			}()
		}
		synctest.Wait()
		w.close()
		for range w.queues {
			if err := <-results; err != ErrClosed {
				t.Fatal(err)
			}
		}
	})
}

func TestWriterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var got []byte
		w := newWriters(1, 1, 1, func(_ int, es []record.Entry, _ bool) error {
			<-release
			got = append(got, es[0].Key...)
			return nil
		})
		results := make(chan error, 3)
		for i := range 3 {
			go func() { results <- w.submit(t.Context(), record.Entry{Key: []byte{byte(i)}}, false) }()
			synctest.Wait()
		}
		done := make(chan struct{})
		go func() { w.close(); close(done) }()
		if err := <-results; err != ErrClosed {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("closed before draining")
		default:
		}
		close(release)
		<-done
		if <-results != nil || <-results != nil || !slices.Equal(got, []byte{0, 1}) {
			t.Fatal(got)
		}
		if err := w.submit(t.Context(), record.Entry{}, false); err != ErrClosed {
			t.Fatal(err)
		}
	})
}

func TestFreshHints(t *testing.T) {
	w := newWriters(3, 1, 1, func(int, []record.Entry, bool) error { return nil })
	defer w.close()
	for i := range 6 {
		if hint := *w.hints.Get().(*int); hint != i%3 {
			t.Fatal(hint)
		}
	}
	for range 2 {
		runtime.GC()
		if err := w.submit(t.Context(), record.Entry{}, false); err != nil {
			t.Fatal(err)
		}
	}
}
