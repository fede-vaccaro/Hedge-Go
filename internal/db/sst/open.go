package sst

import (
	"errors"
	"fmt"
	"io"
	"os"

	"hedgedb/go/internal/db/qf"
)

// Open loads the immutable index at path using the block settings stored in
// the footer. The caller receives one owned reference.
func Open(path string, cfg Config) (*SST, error) {
	return newSST(cfg.Memory).open(path, cfg, allocBytes)
}

func (s *SST) open(path string, cfg Config, alloc allocator) (table *SST, err error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	s.file = file
	defer func() {
		if table == nil {
			s.freeStorage()
			err = errors.Join(err, file.Close())
		}
	}()

	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if size < footerSize {
		return nil, fmt.Errorf("SST footer: %w", io.ErrUnexpectedEOF)
	}
	var buf [footerSize]byte
	if err := readFullAt(file, buf[:], size-footerSize); err != nil {
		return nil, fmt.Errorf("SST footer: %w", err)
	}
	f, err := decodeFooter(buf[:], size)
	if err != nil {
		return nil, err
	}

	if err := s.allocIndex(f, alloc); err != nil {
		return nil, err
	}
	if err := readFullAt(file, s.index.blocks, f.indexOffset); err != nil {
		return nil, fmt.Errorf("SST index: %w", err)
	}
	if cfg.UseQuotientFilter && f.qfSize != 0 {
		minimum, err := qf.Size(f.indexedKeys)
		if err != nil || f.qfSize < int64(minimum) {
			return nil, fmt.Errorf("SST filter: %w", qf.ErrSize)
		}
		if err := s.allocFilter(int(f.qfSize), alloc); err != nil {
			return nil, err
		}
		if err := readFullAt(file, s.filterBytes, f.qfOffset); err != nil {
			return nil, fmt.Errorf("SST filter: %w", err)
		}
		s.filter, err = qf.Open(s.filterBytes)
		if err != nil {
			return nil, fmt.Errorf("SST filter: %w", err)
		}
		if !s.filter.MayContain(qf.Hash(f.smallest)) || !s.filter.MayContain(qf.Hash(f.largest)) {
			return nil, fmt.Errorf("SST filter excludes key range endpoint: %w", qf.ErrCorrupt)
		}
	}
	return s.init(f)
}

func readFullAt(src io.ReaderAt, buf []byte, offset int64) error {
	n, err := src.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return err
	}
	if n != len(buf) {
		return io.ErrUnexpectedEOF
	}
	return nil
}
