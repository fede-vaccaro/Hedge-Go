package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/qf"
	"hedgedb/go/internal/db/record"
)

// Reader holds scratch space for lookups across SSTs. Its zero value is
// ready to use. Concurrent callers need separate readers.
type Reader struct {
	index block.IndexCursor
	buf   []byte
	data  block.BlockDecoder
}

// Query shares a lazily computed hash across SSTs for one point lookup.
// Use a separate query for each key and each concurrent reader.
type Query struct {
	key    []byte
	hash   uint64
	hashed bool
}

// NewQuery borrows key. Keep it unchanged until the last use of the query.
func NewQuery(key []byte) Query {
	return Query{key: key}
}

func (q *Query) keyHash() uint64 {
	if !q.hashed {
		q.hash = qf.Hash(q.key)
		q.hashed = true
	}
	return q.hash
}

// Lookup returns the exact entry and its sequence number. Empty values and
// tombstones both report found. The returned key aliases key and the value
// borrows r until its next use.
func (s *SST) Lookup(r *Reader, key []byte) (entry record.Entry, seqNr uint64, found bool, err error) {
	q := NewQuery(key)
	return s.LookupQuery(r, &q)
}

// LookupQuery is Lookup with a query that can be reused across tables.
func (s *SST) LookupQuery(r *Reader, q *Query) (entry record.Entry, seqNr uint64, found bool, err error) {
	offset, ok := s.findBlockOffset(&r.index, q)
	if !ok {
		return record.Entry{}, 0, false, nil
	}
	if err := s.readDataBlock(r, offset); err != nil {
		return record.Entry{}, 0, false, fmt.Errorf("SST %s data block at %d: %w", s.file.Name(), offset, err)
	}
	payload, err := r.data.Find(q.key)
	if err != nil || payload == nil {
		return record.Entry{}, 0, false, err
	}
	entry, seqNr, err = s.decodeRecord(q.key, payload)
	return entry, seqNr, err == nil, err
}

func (s *SST) findBlockOffset(cursor *block.IndexCursor, q *Query) (int64, bool) {
	if bytes.Compare(q.key, s.footer.smallest) < 0 || bytes.Compare(q.key, s.footer.largest) > 0 {
		return 0, false
	}
	if s.filter.Enabled() && !s.filter.MayContain(q.keyHash()) {
		return 0, false
	}
	id, ok := s.index.findBlockID(cursor, q.key)
	return s.blockOffset(id), ok
}

func (s *SST) blockOffset(id int) int64 {
	return s.footer.dataOffset + int64(id)*int64(s.footer.cfg.BlockSize)
}

func (s *SST) readDataBlock(r *Reader, offset int64) error {
	cfg := s.footer.cfg
	if cap(r.buf) < cfg.BlockSize {
		r.buf = make([]byte, cfg.BlockSize)
	}
	r.buf = r.buf[:cfg.BlockSize]
	if err := readFullAt(s.file, r.buf, offset); err != nil {
		return err
	}
	r.data.ResetWithConfig(cfg, r.buf)
	f, err := r.data.Footer()
	if err != nil {
		return err
	}
	if f.BlockType != block.BlockTypeData || f.KvCount == 0 {
		return block.ErrInvalidTrailer
	}
	return nil
}

func (s *SST) decodeRecord(key, payload []byte) (record.Entry, uint64, error) {
	if len(payload) < 8 {
		return record.Entry{}, 0, io.ErrUnexpectedEOF
	}
	entry, err := record.DecodeForBlock(key, payload[8:], s.footer.cfg)
	if err != nil {
		return record.Entry{}, 0, err
	}
	seqNr := binary.BigEndian.Uint64(payload)
	if seqNr < s.footer.minSeqNr || seqNr > s.footer.maxSeqNr {
		return record.Entry{}, 0, errors.New("SST record sequence outside footer bounds")
	}
	return entry, seqNr, nil
}
