package csl

import "sync"

type testAllocator struct {
	mu     sync.Mutex
	chunks [][]byte
	cur    []byte
	off    int
}

const testChunkSize = 1 << 20

func (a *testAllocator) Alloc(n int) []byte {
	a.mu.Lock()
	defer a.mu.Unlock()

	if n > len(a.cur)-a.off {
		size := testChunkSize
		if n > size {
			size = n
		}
		a.cur = make([]byte, size)
		a.off = 0
		a.chunks = append(a.chunks, a.cur)
	}

	buf := a.cur[a.off : a.off+n : a.off+n]
	a.off += n
	return buf
}
