//go:build !linux

package wal

import "os"

func preallocate(f *os.File, size int64) error {
	info, err := f.Stat()
	if err != nil || info.Size() >= size {
		return err
	}
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Truncate(info.Size())
}

func dropPageCache(f *os.File) {}
