//go:build linux

package wal

import (
	"os"

	"golang.org/x/sys/unix"
)

// preallocate reserves size bytes of blocks for f without moving its end of
// file, so appends still start at offset 0
func preallocate(f *os.File, size int64) error {
	if size == 0 {
		return nil
	}
	return unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, size)
}

// dropPageCache is a best-effort hint that nothing will read f back soon
func dropPageCache(f *os.File) {
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
}
