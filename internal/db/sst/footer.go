package sst

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"hedgedb/go/internal/db/block"

	"github.com/cespare/xxhash"
)

const (
	footerMagic    = "HedgeSST"
	footerVersion  = 1
	footerSmallest = 104
	footerLargest  = footerSmallest + 1 + block.MaxKeyLen
	footerChecksum = footerLargest + 1 + block.MaxKeyLen
	footerSize     = footerChecksum + block.SizeOfChecksum
)

type footer struct {
	cfg                     block.BlockCfg
	dataOffset, indexOffset int64
	qfOffset, qfSize        int64
	dataBlocks, indexBlocks int
	metaIndexKeyBytes       int
	indexedKeys             uint64
	minSeqNr, maxSeqNr      uint64
	smallest, largest       []byte
}

func (f footer) validate(fileSize int64) error {
	if err := f.cfg.Validate(); err != nil {
		return err
	}
	if fileSize < footerSize || f.dataOffset != 0 {
		return errors.New("invalid SST file bounds")
	}
	end := fileSize - footerSize
	if f.qfSize != 0 || f.qfOffset != 0 {
		if f.qfOffset <= 0 || f.qfOffset >= end || f.qfSize != end-f.qfOffset || f.qfSize > math.MaxInt {
			return errors.New("invalid SST filter bounds")
		}
		end = f.qfOffset
	}
	if f.indexOffset <= 0 || f.indexOffset >= end {
		return errors.New("invalid SST index offset")
	}
	size := int64(f.cfg.BlockSize)
	indexBytes := end - f.indexOffset
	if f.indexOffset%size != 0 || f.indexOffset/size != int64(f.dataBlocks) ||
		indexBytes%size != 0 || indexBytes/size != int64(f.indexBlocks) || indexBytes > math.MaxInt {
		return errors.New("SST block counts disagree with section sizes")
	}
	const sequenceAndTag = 8 + 1
	const minIndexEntry = 1 + block.MinKeyLen
	const minDataEntry = minIndexEntry + 1 + sequenceAndTag
	if f.indexBlocks > f.dataBlocks || int64(f.dataBlocks) > indexBytes/minIndexEntry ||
		f.indexedKeys < uint64(f.dataBlocks) || f.indexedKeys > uint64(f.indexOffset)/minDataEntry {
		return errors.New("invalid SST entry counts")
	}
	order := bytes.Compare(f.smallest, f.largest)
	if !f.cfg.Fits(len(f.smallest), sequenceAndTag) || !f.cfg.Fits(len(f.largest), sequenceAndTag) ||
		order > 0 || (order == 0) != (f.indexedKeys == 1) {
		return errors.New("invalid SST key range")
	}
	if f.minSeqNr > f.maxSeqNr || f.indexedKeys == 1 && f.minSeqNr != f.maxSeqNr {
		return errors.New("invalid SST sequence range")
	}
	if uint64(f.metaIndexKeyBytes) > math.MaxUint32 || f.metaIndexKeyBytes < f.indexBlocks {
		return errors.New("invalid SST meta-index size")
	}
	prefixBytes := int64(f.metaIndexKeyBytes - len(f.largest))
	prefixEntries := int64(f.indexBlocks - 1)
	if prefixBytes < prefixEntries*block.MinKeyLen || prefixBytes > prefixEntries*block.MaxKeyLen {
		return errors.New("invalid SST meta-index key lengths")
	}
	return nil
}

func encodeFooter(f footer, fileSize int64) ([]byte, error) {
	if err := f.validate(fileSize); err != nil {
		return nil, err
	}
	buf := make([]byte, footerSize)
	be := binary.BigEndian
	copy(buf, footerMagic)
	be.PutUint32(buf[8:], footerVersion)
	be.PutUint32(buf[12:], uint32(f.cfg.BlockSize))
	be.PutUint64(buf[16:], uint64(f.cfg.RestartGroupSize))
	be.PutUint64(buf[24:], uint64(f.dataOffset))
	be.PutUint64(buf[32:], uint64(f.indexOffset))
	be.PutUint64(buf[40:], uint64(f.qfOffset))
	be.PutUint64(buf[48:], uint64(f.qfSize))
	be.PutUint64(buf[56:], uint64(f.dataBlocks))
	be.PutUint64(buf[64:], uint64(f.indexBlocks))
	be.PutUint64(buf[72:], uint64(f.metaIndexKeyBytes))
	be.PutUint64(buf[80:], f.indexedKeys)
	be.PutUint64(buf[88:], f.minSeqNr)
	be.PutUint64(buf[96:], f.maxSeqNr)
	buf[footerSmallest] = byte(copy(buf[footerSmallest+1:], f.smallest))
	buf[footerLargest] = byte(copy(buf[footerLargest+1:], f.largest))
	be.PutUint32(buf[footerChecksum:], uint32(xxhash.Sum64(buf[:footerChecksum])))
	return buf, nil
}

func decodeFooter(buf []byte, fileSize int64) (footer, error) {
	if len(buf) != footerSize {
		return footer{}, fmt.Errorf("invalid SST footer size: %d", len(buf))
	}
	be := binary.BigEndian
	if be.Uint32(buf[footerChecksum:]) != uint32(xxhash.Sum64(buf[:footerChecksum])) {
		return footer{}, fmt.Errorf("SST footer: %w", block.ErrChecksumInvalid)
	}
	if string(buf[:8]) != footerMagic {
		return footer{}, errors.New("invalid SST footer magic")
	}
	if version := be.Uint32(buf[8:]); version != footerVersion {
		return footer{}, fmt.Errorf("unsupported SST footer version: %d", version)
	}
	for _, offset := range [...]int{16, 56, 64, 72} {
		if be.Uint64(buf[offset:]) > math.MaxInt {
			return footer{}, errors.New("SST footer field overflows int")
		}
	}
	f := footer{
		cfg:               block.BlockCfg{BlockSize: int(be.Uint32(buf[12:])), RestartGroupSize: int(be.Uint64(buf[16:]))},
		dataOffset:        int64(be.Uint64(buf[24:])),
		indexOffset:       int64(be.Uint64(buf[32:])),
		qfOffset:          int64(be.Uint64(buf[40:])),
		qfSize:            int64(be.Uint64(buf[48:])),
		dataBlocks:        int(be.Uint64(buf[56:])),
		indexBlocks:       int(be.Uint64(buf[64:])),
		metaIndexKeyBytes: int(be.Uint64(buf[72:])),
		indexedKeys:       be.Uint64(buf[80:]),
		minSeqNr:          be.Uint64(buf[88:]),
		maxSeqNr:          be.Uint64(buf[96:]),
		smallest:          buf[footerSmallest+1 : footerSmallest+1+int(buf[footerSmallest])],
		largest:           buf[footerLargest+1 : footerLargest+1+int(buf[footerLargest])],
	}
	if err := f.validate(fileSize); err != nil {
		return footer{}, err
	}
	f.smallest = slices.Clone(f.smallest)
	f.largest = slices.Clone(f.largest)
	return f, nil
}
