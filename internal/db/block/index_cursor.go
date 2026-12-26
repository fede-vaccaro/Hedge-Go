package block

import (
	"bytes"
	"fmt"
	"sort"
)

// IndexCursor holds one reader's scratch space for immutable index blocks.
// Its zero value is ready to use. Concurrent readers need separate cursors.
type IndexCursor struct {
	key [MaxKeyLen]byte
}

// Validate checks an index block, including strict key order and every restart
// boundary. The first key borrows buf and the last borrows c until its next use.
// Both keys are nil for an empty block.
func (c *IndexCursor) Validate(cfg BlockCfg, buf []byte) (first, last []byte, count int, err error) {
	footer, restarts, err := cfg.checkTrailer(buf)
	if err != nil {
		return nil, nil, 0, err
	}
	if footer.BlockType != BlockTypeIndex {
		return nil, nil, 0, ErrInvalidTrailer
	}

	count = int(footer.KvCount)
	end := len(buf) - cfg.trailerLen(restarts)
	offsets := buf[end:]
	it := BlockIterator{key: c.key[:0]}
	it.buf.Reset(buf[:end])
	var prev [MaxKeyLen]byte
	for n := range count {
		previous := prev[:copy(prev[:], it.key)]
		if n&(cfg.RestartGroupSize-1) == 0 {
			if cfg.readIndex(offsets) != uint32(end-it.buf.Len()) {
				return nil, nil, 0, ErrInvalidTrailer
			}
			offsets = offsets[cfg.indexWidth():]
			err = it.decodeRestartKey()
		} else {
			err = it.decodeDeltaKey()
		}
		if err != nil {
			return nil, nil, 0, fmt.Errorf("index entry %d: %w", n, err)
		}
		if bytes.Compare(previous, it.key) >= 0 {
			return nil, nil, 0, fmt.Errorf("index entry %d is out of order", n)
		}
	}
	for _, b := range buf[end-it.buf.Len() : end] {
		if b != 0 {
			return nil, nil, 0, ErrInvalidTrailer
		}
	}
	if count == 0 {
		return nil, nil, 0, nil
	}
	return restartKey(buf, 0), it.key, count, nil
}

// SeekGE returns the zero-based ordinal of the first key at or above target,
// or the entry count and false. The caller must have validated buf with cfg
// and kept its bytes immutable.
func (c *IndexCursor) SeekGE(cfg BlockCfg, buf, target []byte) (ordinal int, found bool) {
	restarts, entries := cfg.readCounts(buf)
	if entries == 0 {
		return 0, false
	}
	offsets := buf[len(buf)-cfg.trailerLen(int(restarts)):]
	offset := func(n int) int {
		return int(cfg.readIndex(offsets[n*cfg.indexWidth():]))
	}
	group := sort.Search(int(restarts), func(n int) bool {
		return bytes.Compare(restartKey(buf, offset(n)), target) > 0
	}) - 1
	if group < 0 {
		return 0, true
	}

	ordinal = group * cfg.RestartGroupSize
	start := offset(group)
	key := restartKey(buf, start)
	if bytes.Equal(key, target) {
		return ordinal, true
	}
	copy(c.key[:], key)
	pos := start + SizeOfByte + len(key)
	limit := min(ordinal+cfg.RestartGroupSize, int(entries))
	for ordinal++; ordinal < limit; ordinal++ {
		shared, delta := DecodeKeySize(buf[pos]), DecodeKeySize(buf[pos+1])
		pos += 2
		copy(c.key[shared:], buf[pos:pos+delta])
		pos += delta
		if bytes.Compare(c.key[:shared+delta], target) >= 0 {
			return ordinal, true
		}
	}
	return ordinal, ordinal < int(entries)
}
