package csl

// Allocator is where a list gets every byte it uses: node headers, towers,
// inlined keys and values.
//
// Alloc returns exactly n bytes that no other hand-out overlaps, never nil, and
// 8-byte aligned whenever n is a multiple of 8. It is called from several
// goroutines at once, and its bytes need not be zeroed.
type Allocator interface {
	Alloc(n int) []byte
}
