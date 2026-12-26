package block

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"

	"hedgedb/go/internal/db/keys"

	"github.com/cespare/xxhash"
	"golang.org/x/exp/constraints"
)

const MaxKeyLen = keys.MaxKeyLen
const MinKeyLen = keys.MinKeyLen

var (
	ErrInvalidBlockSize        = errors.New("invalid block size")
	ErrInvalidRestartGroupSize = errors.New("restart group size must be a positive power of two")
	ErrCommitted               = errors.New("block encoder is already committed")
	ErrInvalidKeyLen           = keys.ErrInvalidKeyLen
	ErrIndexValue              = errors.New("index entries cannot contain values")
	ErrBufferFull              = errors.New("buffer full")
)

const (
	SizeOfByte               = 1
	SizeOfUint16             = 2
	SizeOfChecksum           = 4
	offsetBufInitialCapacity = MaxKeyLen * 2
)

// BlockCfg selects the fixed block size and restart interval. Offsets and
// counts use 16 bits through 64 KiB and 32 bits for larger blocks.
type BlockCfg struct {
	BlockSize        int
	RestartGroupSize int // Must be a power of 2
}

func DefaultBlockCfg() BlockCfg {
	return BlockCfg{
		BlockSize:        4 * 1024,
		RestartGroupSize: 4,
	}
}

// WithDefaults fills zero fields with the default block settings.
func (cfg BlockCfg) WithDefaults() BlockCfg {
	defaults := DefaultBlockCfg()
	if cfg.BlockSize == 0 {
		cfg.BlockSize = defaults.BlockSize
	}
	if cfg.RestartGroupSize == 0 {
		cfg.RestartGroupSize = defaults.RestartGroupSize
	}
	return cfg
}

// Validate checks that the block can hold at least one entry and that all
// offsets and counts are representable.
func (cfg BlockCfg) Validate() error {
	if cfg.BlockSize < BlockTypeData.restartSize(MinKeyLen, 0)+cfg.trailerLen(1) || uint64(cfg.BlockSize) > math.MaxUint32 {
		return fmt.Errorf("%w: %d", ErrInvalidBlockSize, cfg.BlockSize)
	}
	if n := cfg.RestartGroupSize; n <= 0 || n&(n-1) != 0 {
		return ErrInvalidRestartGroupSize
	}
	return nil
}

func (cfg BlockCfg) indexWidth() int {
	if cfg.BlockSize > 1<<16 {
		return 4
	}
	return SizeOfUint16
}

func (cfg BlockCfg) trailerLen(nOffsets int) int {
	return (nOffsets+2)*cfg.indexWidth() + SizeOfUint16 + SizeOfChecksum
}

func (cfg BlockCfg) appendIndex(dst []byte, n uint32) []byte {
	if cfg.indexWidth() == SizeOfUint16 {
		return binary.BigEndian.AppendUint16(dst, uint16(n))
	}
	return binary.BigEndian.AppendUint32(dst, n)
}

// BlockType specifies the entry layout in the block trailer.
type BlockType uint16

const (
	BlockTypeData  BlockType = 0
	BlockTypeIndex BlockType = 1
)

type BlockFooter struct {
	KvCount   uint32
	BlockType BlockType
}

type BlockEncoder struct {
	cfg       BlockCfg
	blockType BlockType
	buf       []byte
	lastKey   []byte
	offsets   []uint32
	kvCount   uint32
	committed bool
}

// NewEncoder panics if cfg is invalid.
func NewEncoder(cfg BlockCfg) *BlockEncoder {
	if err := cfg.Validate(); err != nil {
		panic(err)
	}
	return newEncoder(cfg, make([]byte, 0, cfg.BlockSize))
}

// NewIndexEncoder encodes only keys, omitting even the value length.
// Push accepts nil or an empty value. Reset preserves the block type.
func NewIndexEncoder(cfg BlockCfg) *BlockEncoder {
	e := NewEncoder(cfg)
	e.blockType = BlockTypeIndex
	return e
}

// NewEncoderWithBuf panics if cfg is invalid or the buffer capacity differs
// from the configured block size.
func NewEncoderWithBuf(cfg BlockCfg, buf []byte) *BlockEncoder {
	if err := cfg.Validate(); err != nil {
		panic(err)
	}
	if cap(buf) != cfg.BlockSize {
		panic(fmt.Sprintf("Invalid buffer capacity: %d, should be %d", cap(buf), cfg.BlockSize))
	}
	return newEncoder(cfg, buf[:0])
}

func newEncoder(cfg BlockCfg, buf []byte) *BlockEncoder {
	return &BlockEncoder{
		cfg:     cfg,
		buf:     buf,
		lastKey: make([]byte, 0, MaxKeyLen),
		offsets: make([]uint32, 0, offsetBufInitialCapacity),
	}
}

// Reset brings the encoder back to its initial state, keeping its buffers.
func (e *BlockEncoder) Reset() {
	e.buf = e.buf[:0]
	e.lastKey = e.lastKey[:0]
	e.offsets = e.offsets[:0]
	e.kvCount = 0
	e.committed = false
}

func (e *BlockEncoder) Push(key, value []byte) error {
	if e.committed {
		return ErrCommitted
	}

	if len(key) < MinKeyLen || len(key) > MaxKeyLen {
		return ErrInvalidKeyLen
	}
	if e.blockType == BlockTypeIndex && len(value) != 0 {
		return ErrIndexValue
	}

	if int(e.kvCount)&(e.cfg.RestartGroupSize-1) != 0 {
		return e.pushAsDeltaKey(key, value)
	}

	return e.pushAsRestartKey(key, value)
}

// Commit serializes the block; a Push that does not fit does it automatically.
func (e *BlockEncoder) Commit() error {
	if e.committed {
		return ErrCommitted
	}
	e.commit()
	return nil
}

func (e *BlockEncoder) Bytes() []byte {
	return e.buf
}

func (e *BlockEncoder) KvCount() int {
	return int(e.kvCount)
}

func (e *BlockEncoder) commit() {
	paddingLen := e.cfg.BlockSize - len(e.buf) - e.cfg.trailerLen(len(e.offsets))
	if paddingLen < 0 {
		panic(fmt.Sprintf("block padding before last section (len %d) cannot be < 0", paddingLen))
	}

	e.buf = append(e.buf, make([]byte, paddingLen)...)
	for _, offset := range e.offsets {
		e.buf = e.cfg.appendIndex(e.buf, offset)
	}
	e.buf = e.cfg.appendIndex(e.buf, uint32(len(e.offsets)))
	e.buf = e.cfg.appendIndex(e.buf, e.kvCount)
	e.buf = binary.BigEndian.AppendUint16(e.buf, uint16(e.blockType))
	e.buf = binary.BigEndian.AppendUint32(e.buf, uint32(xxhash.Sum64(e.buf)))

	if len(e.buf) != e.cfg.BlockSize {
		panic(fmt.Sprintf("invalid written block size: %d but should be %d", len(e.buf), e.cfg.BlockSize))
	}

	e.committed = true
}

func VaruintLength[T constraints.Integer](v T) int {
	var zero T
	if v == zero {
		return 1
	}

	return (bits.Len(uint(v)) + 6) / 7
}

func (e *BlockEncoder) keepLastKey(src []byte) {
	e.lastKey = e.lastKey[:0]
	e.lastKey = append(e.lastKey, src...)
}

func EncodeKeySize(v int) byte {
	return keys.EncodeKeySize(v)
}

func DecodeKeySize(v byte) int {
	return keys.DecodeKeySize(v)
}

func FindSharedPrefixLen(a, b []byte) int {
	minLen := min(min(len(a), len(b)), MaxKeyLen-1)

	var i = 0

	for i < minLen && a[i] == b[i] {
		i++
	}

	return i
}

func (t BlockType) valueSize(n int) int {
	if t == BlockTypeIndex {
		return 0
	}
	return VaruintLength(n) + n
}

func (t BlockType) restartSize(keyLen, valueLen int) int {
	return SizeOfByte + keyLen + t.valueSize(valueLen)
}

func (e *BlockEncoder) appendValue(value []byte) {
	if e.blockType == BlockTypeData {
		e.buf = binary.AppendUvarint(e.buf, uint64(len(value)))
		e.buf = append(e.buf, value...)
	}
}

// Fits reports whether a key and value fit in an empty data block.
func (cfg BlockCfg) Fits(keyLen, valueLen int) bool {
	return keyLen >= MinKeyLen && keyLen <= MaxKeyLen && valueLen >= 0 && valueLen <= cfg.BlockSize &&
		cfg.Validate() == nil && BlockTypeData.restartSize(keyLen, valueLen)+cfg.trailerLen(1) <= cfg.BlockSize
}

func (e *BlockEncoder) pushAsRestartKey(key, value []byte) error {
	spaceNeeded := e.blockType.restartSize(len(key), len(value))

	if len(e.buf)+spaceNeeded+e.cfg.trailerLen(len(e.offsets)+1) > e.cfg.BlockSize {
		e.commit()
		return ErrBufferFull
	}

	e.keepLastKey(key)
	e.kvCount++

	offs := uint32(len(e.buf))
	e.offsets = append(e.offsets, offs)

	bufLenBefore := len(e.buf)

	e.buf = append(e.buf, EncodeKeySize(len(key)))
	e.buf = append(e.buf, key...)
	e.appendValue(value)

	if len(e.buf)-bufLenBefore != spaceNeeded {
		panic(fmt.Sprintf("Invalid encoder buffer length after pushing restart key. Before %d After %d", bufLenBefore, len(e.buf)))
	}

	return nil
}

func (e *BlockEncoder) pushAsDeltaKey(key, value []byte) error {
	sharedPrefixLen := FindSharedPrefixLen(e.lastKey, key)

	spaceNeeded := 2*SizeOfByte + len(key) - sharedPrefixLen + e.blockType.valueSize(len(value))

	if len(e.buf)+spaceNeeded+e.cfg.trailerLen(len(e.offsets)) > e.cfg.BlockSize {
		e.commit()
		return ErrBufferFull
	}

	e.keepLastKey(key)
	e.kvCount++

	bufLenBefore := len(e.buf)

	e.buf = append(e.buf, EncodeKeySize(sharedPrefixLen))
	e.buf = append(e.buf, EncodeKeySize(len(key)-sharedPrefixLen))
	e.buf = append(e.buf, key[sharedPrefixLen:]...)
	e.appendValue(value)

	if len(e.buf)-bufLenBefore != spaceNeeded {
		panic(fmt.Sprintf("Invalid encoder buffer length after pushing delta key. Before %d After %d", bufLenBefore, len(e.buf)))
	}

	return nil
}
