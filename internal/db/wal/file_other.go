//go:build !linux

package wal

import "os"

// preallocate has no portable counterpart to fallocate(2): the file is grown
// sparsely and shrunk back, which reserves nothing but keeps New's contract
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
