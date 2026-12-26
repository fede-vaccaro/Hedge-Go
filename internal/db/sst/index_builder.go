package sst

import (
	"bytes"

	"hedgedb/go/internal/db/block"
)

func separator(dst, last, next []byte) []byte {
	for i := block.FindSharedPrefixLen(last, next); i+1 < len(last); i++ {
		if last[i] == 0xff {
			continue
		}
		candidate := append(dst[:0], last[:i+1]...)
		candidate[i]++
		if bytes.Compare(candidate, next) < 0 {
			return candidate
		}
	}
	return last
}

type indexBuilder struct {
	encoder           *block.BlockEncoder
	blocks            []byte
	lastKeyLen        int
	metaIndexKeyBytes int
}

func newIndexBuilder(cfg block.BlockCfg) *indexBuilder {
	return &indexBuilder{encoder: block.NewIndexEncoder(cfg)}
}

func (b *indexBuilder) add(last, next []byte) error {
	var buf [block.MaxKeyLen]byte
	return b.push(separator(buf[:0], last, next))
}

func (b *indexBuilder) push(key []byte) error {
	err := b.encoder.Push(key, nil)
	if err == block.ErrBufferFull && b.encoder.KvCount() > 0 {
		b.emit()
		b.encoder.Reset()
		err = b.encoder.Push(key, nil)
	}
	if err != nil {
		return err
	}
	b.lastKeyLen = len(key)
	return nil
}

func (b *indexBuilder) emit() {
	b.blocks = append(b.blocks, b.encoder.Bytes()...)
	b.metaIndexKeyBytes += b.lastKeyLen
}

func (b *indexBuilder) finish(last []byte) error {
	if err := b.push(last); err != nil {
		return err
	}
	if err := b.encoder.Commit(); err != nil {
		return err
	}
	b.emit()
	return nil
}
