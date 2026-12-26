package sst

import (
	"bytes"
	"fmt"
	"math"
	"sort"

	"hedgedb/go/internal/db/block"
)

type metaIndexEntry struct {
	base      int
	keyOffset uint32
	keyLen    uint8
}

type residentIndex struct {
	cfg        block.BlockCfg
	blocks     []byte
	meta       []metaIndexEntry
	keys       []byte
	dataBlocks int
}

func openIndex(cfg block.BlockCfg, blocks []byte, meta []metaIndexEntry, keys []byte) (residentIndex, error) {
	if err := cfg.Validate(); err != nil {
		return residentIndex{}, err
	}
	if len(blocks) == 0 || len(blocks)%cfg.BlockSize != 0 {
		return residentIndex{}, fmt.Errorf("invalid index size: %d bytes", len(blocks))
	}
	if len(meta) != len(blocks)/cfg.BlockSize || uint64(len(keys)) > math.MaxUint32 {
		return residentIndex{}, fmt.Errorf("invalid meta-index size: %d entries, %d key bytes", len(meta), len(keys))
	}

	idx := residentIndex{cfg: cfg, blocks: blocks, meta: meta, keys: keys}
	var cursor block.IndexCursor
	var previous []byte
	offset := 0
	for i := range meta {
		first, last, count, err := cursor.Validate(cfg, idx.indexBlock(i))
		if err != nil {
			return residentIndex{}, fmt.Errorf("index block %d: %w", i, err)
		}
		if count == 0 || bytes.Compare(previous, first) >= 0 {
			return residentIndex{}, fmt.Errorf("index block %d is empty or out of order", i)
		}
		if len(last) > len(keys)-offset {
			return residentIndex{}, fmt.Errorf("meta-index key storage exhausted at block %d", i)
		}
		meta[i] = metaIndexEntry{base: idx.dataBlocks, keyOffset: uint32(offset), keyLen: uint8(len(last))}
		previous = keys[offset : offset+len(last)]
		copy(previous, last)
		offset += len(last)
		idx.dataBlocks += count
	}
	if offset != len(keys) {
		return residentIndex{}, fmt.Errorf("meta-index needs %d key bytes, got %d", offset, len(keys))
	}
	return idx, nil
}

func (idx *residentIndex) indexBlock(i int) []byte {
	size := idx.cfg.BlockSize
	return idx.blocks[i*size : (i+1)*size]
}

func (idx *residentIndex) findIndexBlock(target []byte) int {
	return sort.Search(len(idx.meta), func(i int) bool {
		entry := idx.meta[i]
		start := int(entry.keyOffset)
		return bytes.Compare(idx.keys[start:start+int(entry.keyLen)], target) >= 0
	})
}

func (idx *residentIndex) findBlockID(cursor *block.IndexCursor, target []byte) (int, bool) {
	i := idx.findIndexBlock(target)
	if i == len(idx.meta) {
		return idx.dataBlocks, false
	}
	local, found := cursor.SeekGE(idx.cfg, idx.indexBlock(i), target)
	return idx.meta[i].base + local, found
}
