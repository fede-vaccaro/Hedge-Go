//go:build !linux

package wal

import "os"

// There is no portable fallocate(2): growing the file sparsely and shrinking it
// back reserves nothing, but keeps New's contract
func preallocate(f *os.File, size int64) error {
	if size == 0 {
		return nil
	}
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Truncate(0)
}

func dropPageCache(f *os.File) {}
