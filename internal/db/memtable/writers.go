package memtable

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"unsafe"

	"hedgedb/go/internal/db/record"
)

type request struct {
	entry     record.Entry
	syncWrite bool
	done      chan error
}

type dispatchStripe struct {
	sync.RWMutex
	_ [cacheLineSize - unsafe.Sizeof(sync.RWMutex{})]byte
}

type writers struct {
	queues   []chan request
	hints    sync.Pool
	stop     chan struct{}
	dispatch []dispatchStripe
	wg       sync.WaitGroup
}

type consumeBatch func(int, []record.Entry, bool) error

func newWriters(n, depth, limit int, consume consumeBatch) *writers {
	w := &writers{
		queues:   make([]chan request, n),
		dispatch: make([]dispatchStripe, n),
		stop:     make(chan struct{}),
	}
	var next atomic.Uint64
	w.hints.New = func() any {
		i := int((next.Add(1) - 1) % uint64(n))
		return &i
	}
	for i := range w.queues {
		q := make(chan request, depth)
		w.queues[i] = q
		w.wg.Go(func() { runWriter(i, q, limit, consume) })
	}
	return w
}

func runWriter(i int, q <-chan request, limit int, consume consumeBatch) {
	entries := make([]record.Entry, limit)
	results := make([]chan error, limit)
	for first := range q {
		entries[0], results[0] = first.entry, first.done
		syncWrite := first.syncWrite
		n := 1
	drain:
		for n < limit {
			select {
			case r, ok := <-q:
				if !ok {
					break drain
				}
				entries[n], results[n] = r.entry, r.done
				syncWrite = syncWrite || r.syncWrite
				n++
			default:
				break drain
			}
		}
		err := consume(i, entries[:n], syncWrite)
		clear(entries[:n])
		for _, done := range results[:n] {
			done <- err
		}
		clear(results[:n])
	}
}

func (w *writers) submit(ctx context.Context, e record.Entry, syncWrite bool) error {
	r := request{e, syncWrite, make(chan error, 1)}
	hint := w.hints.Get().(*int)
	_, err := w.send(ctx, r, hint)
	w.hints.Put(hint)
	if err != nil {
		return err
	}
	return <-r.done
}

func (w *writers) send(ctx context.Context, r request, hint *int) (bool, error) {
	stripe := &w.dispatch[*hint]
	stripe.RLock()
	defer stripe.RUnlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	select {
	case <-w.stop:
		return false, ErrClosed
	default:
	}
	select {
	case w.queues[*hint] <- r:
		return false, nil
	default:
	}
	n := len(w.queues)
	if n > 1 {
		*hint = (*hint + 1 + rand.IntN(n-1)) % n
	}
	select {
	case w.queues[*hint] <- r:
		return n > 1, nil
	case <-ctx.Done():
		return false, ctx.Err()
	case <-w.stop:
		return false, ErrClosed
	}
}

func (w *writers) close() {
	close(w.stop)
	for i := range w.dispatch {
		w.dispatch[i].Lock()
	}
	for _, q := range w.queues {
		close(q)
	}
	for i := range w.dispatch {
		w.dispatch[i].Unlock()
	}
	w.wg.Wait()
}
