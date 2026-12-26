package sst

import (
	"bytes"
	"fmt"
	"slices"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

// Iterator scans an SST in key order, including tombstones. Do not copy it.
// KeyRef and ValueRef borrow storage until the next Next, SeekGE or Close.
type Iterator struct {
	table        *SST
	reader       Reader
	lower, upper []byte
	id, last     int
	cursor       *block.BlockIterator
	entry        record.Entry
	seqNr        uint64
	err          error
}

// Iterator copies the bounds and positions the cursor at the first key in
// [lower, upper). A nil bound is unbounded. Call Close even on early exit
// or a failed seek to release the iterator's own reference.
func (s *SST) Iterator(lower, upper []byte) *Iterator {
	it := &Iterator{
		table: s.Acquire(), lower: slices.Clone(lower), upper: slices.Clone(upper),
		last: s.footer.dataBlocks - 1,
	}
	if upper != nil && bytes.Compare(upper, s.footer.largest) <= 0 {
		it.last, _ = s.index.findBlockID(&it.reader.index, upper)
	}
	it.SeekGE(lower)
	return it
}

// SeekGE moves to the first in-range key at or above target, even after
// exhaustion. It reports whether the cursor is valid.
func (it *Iterator) SeekGE(target []byte) bool {
	if it.table == nil || it.err != nil {
		return false
	}
	if bytes.Compare(target, it.lower) < 0 {
		target = it.lower
	}
	if bytes.Compare(target, it.table.footer.smallest) <= 0 {
		target = it.table.footer.smallest
	}
	if it.upper != nil && bytes.Compare(target, it.upper) >= 0 {
		return it.stop(nil)
	}
	id, ok := it.table.index.findBlockID(&it.reader.index, target)
	if !ok {
		return it.stop(nil)
	}
	var key [block.MaxKeyLen]byte
	return it.readBlock(id, append(key[:0], target...))
}

// Next advances to the following entry and reports whether it is valid.
func (it *Iterator) Next() bool {
	if !it.Valid() {
		return false
	}
	if it.cursor.IsBlockFullyRead() {
		return it.readBlock(it.id+1, nil)
	}
	return it.position(it.cursor.Forward())
}

func (it *Iterator) readBlock(id int, target []byte) bool {
	for ; id <= it.last; id++ {
		it.id = id
		if err := it.table.readDataBlock(&it.reader, it.table.blockOffset(id)); err != nil {
			return it.stop(err)
		}
		if target == nil {
			cursor, err := it.reader.data.BlockIter()
			if err != nil {
				return it.stop(err)
			}
			it.cursor = cursor
			return it.position(cursor.Forward())
		}
		cursor, _, found, err := it.reader.data.SeekGE(target)
		if err != nil {
			return it.stop(err)
		}
		if found {
			it.cursor = cursor
			return it.position(nil)
		}
		target = nil
	}
	return it.stop(nil)
}

func (it *Iterator) position(err error) bool {
	if err != nil {
		return it.stop(err)
	}
	key := it.cursor.KeyRef()
	if it.id == it.last && it.upper != nil && bytes.Compare(key, it.upper) >= 0 {
		return it.stop(nil)
	}
	it.entry, it.seqNr, err = it.table.decodeRecord(key, it.cursor.ValueRef())
	if err != nil {
		return it.stop(err)
	}
	return true
}

func (it *Iterator) stop(err error) bool {
	it.cursor = nil
	it.entry = record.Entry{}
	it.seqNr = 0
	if err != nil {
		it.err = fmt.Errorf("SST %s data block at %d: %w", it.table.file.Name(), it.table.blockOffset(it.id), err)
	}
	return false
}

// Valid reports whether the cursor is positioned on an entry.
func (it *Iterator) Valid() bool { return it.cursor != nil }

// KeyRef returns the current user key.
func (it *Iterator) KeyRef() []byte { return it.entry.Key }

// ValueRef returns the current value, empty for tombstones.
func (it *Iterator) ValueRef() []byte { return it.entry.Value }

// SeqNr returns the current record's sequence number.
func (it *Iterator) SeqNr() uint64 { return it.seqNr }

// Kind distinguishes a value from a tombstone.
func (it *Iterator) Kind() record.Kind { return it.entry.Kind }

// Err returns the first read or decoding error. An error stops iteration permanently.
func (it *Iterator) Err() error { return it.err }

// Close releases the table reference and discards the cursor. Repeated calls are safe.
func (it *Iterator) Close() error {
	table := it.table
	if table == nil {
		return nil
	}
	*it = Iterator{err: it.err}
	return table.Release()
}
