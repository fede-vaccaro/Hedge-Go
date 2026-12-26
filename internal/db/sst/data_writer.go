package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/qf"
	"hedgedb/go/internal/db/record"
)

type dataWriter struct {
	dst     io.Writer
	encoder *block.BlockEncoder
	index   *indexBuilder
	footer  footer
	value   []byte
	filter  *qf.Builder
	maxKeys uint64
}

func newDataWriter(cfg block.BlockCfg, dst io.Writer) *dataWriter {
	return &dataWriter{
		dst:     dst,
		encoder: block.NewEncoder(cfg),
		index:   newIndexBuilder(cfg),
		footer:  footer{cfg: cfg},
	}
}

func (w *dataWriter) add(e record.Entry, seqNr uint64) error {
	f := &w.footer
	if err := e.ValidateForBlock(f.cfg); err != nil {
		return err
	}
	if bytes.Compare(f.largest, e.Key) >= 0 {
		return errors.New("SST keys must be strictly increasing")
	}
	if w.filter != nil && f.indexedKeys >= w.maxKeys {
		return errors.New("filtered SST build exceeded MaxKeys")
	}

	w.value = e.AppendPayload(binary.BigEndian.AppendUint64(w.value[:0], seqNr))
	err := w.encoder.Push(e.Key, w.value)
	if err == block.ErrBufferFull {
		if err := w.emit(); err != nil {
			return err
		}
		if err := w.index.add(f.largest, e.Key); err != nil {
			return err
		}
		w.encoder.Reset()
		err = w.encoder.Push(e.Key, w.value)
	}
	if err != nil {
		return err
	}
	if w.filter != nil {
		if err := w.filter.Add(qf.Hash(e.Key)); err != nil {
			return err
		}
	}

	if f.indexedKeys == 0 {
		f.smallest = slices.Clone(e.Key)
		f.minSeqNr = seqNr
	}
	f.largest = append(f.largest[:0], e.Key...)
	f.minSeqNr = min(f.minSeqNr, seqNr)
	f.maxSeqNr = max(f.maxSeqNr, seqNr)
	f.indexedKeys++
	return nil
}

func writeFull(dst io.Writer, buf []byte) error {
	n, err := dst.Write(buf)
	if err == nil && n != len(buf) {
		return io.ErrShortWrite
	}
	return err
}

func (w *dataWriter) emit() error {
	if err := writeFull(w.dst, w.encoder.Bytes()); err != nil {
		return err
	}
	w.footer.dataBlocks++
	return nil
}

func (w *dataWriter) finish() error {
	f := &w.footer
	if f.indexedKeys == 0 {
		return nil
	}
	if err := w.encoder.Commit(); err != nil {
		return err
	}
	if err := w.emit(); err != nil {
		return err
	}
	if err := w.index.finish(f.largest); err != nil {
		return err
	}
	f.indexOffset = int64(f.dataBlocks) * int64(f.cfg.BlockSize)
	f.indexBlocks = len(w.index.blocks) / f.cfg.BlockSize
	f.metaIndexKeyBytes = w.index.metaIndexKeyBytes
	return nil
}
