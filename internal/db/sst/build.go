package sst

import (
	"errors"
	"os"

	"hedgedb/go/internal/db/qf"
	"hedgedb/go/internal/db/record"
)

// Build writes and syncs a new SST at path. The stream calls add synchronously
// in strictly increasing key order and may reuse entry bytes after each call.
// The add function is valid only during the stream call.
// An empty stream returns (nil, nil) without creating a file.
// A nonempty build transfers one reference to the caller.
func Build(path string, cfg Config, stream func(add func(record.Entry, uint64) error) error) (*SST, error) {
	return newSST(cfg.Memory).build(path, cfg, stream, allocBytes)
}

func (s *SST) build(path string, cfg Config, stream func(add func(record.Entry, uint64) error) error, alloc allocator) (table *SST, err error) {
	cfg.Block = cfg.Block.WithDefaults()
	if err := cfg.Block.Validate(); err != nil {
		return nil, err
	}

	var file *os.File
	var writer *dataWriter
	var addErr error
	defer func() {
		addErr = os.ErrClosed
		writer = nil
		if file != nil && table == nil {
			s.freeStorage()
			err = errors.Join(err, removeOutput(file), file.Close())
		}
	}()

	err = stream(func(entry record.Entry, seqNr uint64) error {
		if addErr != nil {
			return addErr
		}
		if writer == nil {
			file, addErr = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
			if addErr != nil {
				return addErr
			}
			s.file = file
			writer = newDataWriter(cfg.Block, file)
			if cfg.UseQuotientFilter {
				addErr = s.initFilter(writer, cfg.MaxKeys, alloc)
				if addErr != nil {
					return addErr
				}
			}
		}
		addErr = writer.add(entry, seqNr)
		return addErr
	})
	if addErr != nil && !errors.Is(err, addErr) {
		err = errors.Join(err, addErr)
	}
	if err != nil || writer == nil {
		return nil, err
	}

	if err := writer.finish(); err != nil {
		return nil, err
	}
	f, blocks := writer.footer, writer.index.blocks
	end := f.indexOffset + int64(len(blocks))
	if writer.filter != nil {
		s.filter, err = writer.filter.Finish()
		if err != nil {
			return nil, err
		}
		f.qfOffset, f.qfSize = end, int64(len(s.filterBytes))
		end += f.qfSize
	}
	buf, err := encodeFooter(f, end+footerSize)
	if err != nil {
		return nil, err
	}
	if err := s.allocIndex(f, alloc); err != nil {
		return nil, err
	}
	copy(s.index.blocks, blocks)
	if err := writeFull(file, s.index.blocks); err != nil {
		return nil, err
	}
	if s.filter.Enabled() {
		if err := writeFull(file, s.filterBytes); err != nil {
			return nil, err
		}
	}
	if err := writeFull(file, buf); err != nil {
		return nil, err
	}
	if err := file.Sync(); err != nil {
		return nil, err
	}
	return s.init(f)
}

func (s *SST) initFilter(w *dataWriter, maxKeys uint64, alloc allocator) error {
	if maxKeys == 0 {
		return errors.New("filtered SST build requires MaxKeys")
	}
	size, err := qf.Size(maxKeys)
	if err != nil {
		return err
	}
	w.maxKeys = maxKeys
	if err := s.allocFilter(size, alloc); err != nil {
		return err
	}
	w.filter, err = qf.NewBuilder(s.filterBytes)
	return err
}

func removeOutput(file *os.File) error {
	created, err := file.Stat()
	if err != nil {
		return err
	}
	current, err := os.Lstat(file.Name())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !os.SameFile(created, current) {
		return err
	}
	return os.Remove(file.Name())
}
