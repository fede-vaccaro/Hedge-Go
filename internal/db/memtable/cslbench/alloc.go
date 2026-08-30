package cslbench

// Allocator is where a list gets every byte it uses: node headers, towers,
// inlined keys and values. The memtable's arena is the one that matters; a list
// holds on to it for its whole life, which is what keeps its nodes reachable.
//
// Alloc returns exactly n bytes that no other hand-out overlaps, never nil, and
// 8-byte aligned whenever n is a multiple of 8 — which is what lets a node be
// cast straight onto them. It is called from several goroutines at once, and
// its bytes need not be zeroed.
type Allocator interface {
	Alloc(n int) []byte
}
