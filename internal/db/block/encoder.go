package block

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"unsafe"

	"hedgedb/go/internal/db/keys"

	"github.com/cespare/xxhash"
	"golang.org/x/exp/constraints"
)

const MaxKeyLen = keys.MaxKeyLen
const MinKeyLen = keys.MinKeyLen

var (
	ErrCommitted     = errors.New("block encoder is already committed")
	ErrInvalidKeyLen = keys.ErrInvalidKeyLen
	ErrBufferFull    = errors.New("buffer full")
)

const (
	SizeOfByte               = int(unsafe.Sizeof(byte(0)))
	SizeOfUint16             = int(unsafe.Sizeof(uint16(0)))
	SizeOfFooter             = int(unsafe.Sizeof(BlockFooter{}))
	SizeOfChecksum           = int(unsafe.Sizeof(uint32(0)))
	SizeOfFooterAndChecksum  = SizeOfFooter + SizeOfChecksum
	SizeOfRestartKeyOffset   = SizeOfUint16
	SizeOfRestartKeyOffsets  = SizeOfUint16
	SizeOfRestartCount       = SizeOfUint16
	offsetBufInitialCapacity = MaxKeyLen * 2
)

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

type BlockType uint16

type BlockFooter struct {
	KvCount   uint16
	BlockType uint16
}

type BlockEncoder struct {
	cfg              BlockCfg
	buf              []byte
	lastKey          []byte
	offsets          []uint16
	kvCount          uint32
	restartKeysCount uint32
	committed        bool
	footer           BlockFooter
}

func NewEncoder(cfg BlockCfg) *BlockEncoder {
	return &BlockEncoder{
		cfg:              cfg,
		buf:              make([]byte, 0, cfg.BlockSize),
		lastKey:          make([]byte, 0, MaxKeyLen),
		offsets:          make([]uint16, 0, offsetBufInitialCapacity),
		kvCount:          0,
		restartKeysCount: 0,
		committed:        false,
		footer:           BlockFooter{},
	}
}

func NewEncoderWithBuf(cfg BlockCfg, buf []byte) *BlockEncoder {
	if cap(buf) != cfg.BlockSize {
		panic(fmt.Sprintf("Invalid buffer capacity: %d, should be %d", cap(buf), cfg.BlockSize))
	}

	return &BlockEncoder{
		cfg:              cfg,
		buf:              buf[:0],
		lastKey:          make([]byte, 0, MaxKeyLen),
		offsets:          make([]uint16, 0, offsetBufInitialCapacity),
		kvCount:          0,
		restartKeysCount: 0,
		committed:        false,
		footer:           BlockFooter{},
	}
}

// Reset brings the encoder back to its initial state, keeping its buffers.
func (e *BlockEncoder) Reset() {
	e.buf = e.buf[:0]
	e.lastKey = e.lastKey[:0]
	e.offsets = e.offsets[:0]
	e.kvCount = 0
	e.restartKeysCount = 0
	e.committed = false
	e.footer = BlockFooter{}
}

func (e *BlockEncoder) Push(key, value []byte) error {
	if e.committed == true {
		return ErrCommitted
	}

	if len(key) < MinKeyLen || len(key) > MaxKeyLen {
		return ErrInvalidKeyLen
	}

	if (e.kvCount & (uint32(e.cfg.RestartGroupSize) - 1)) != 0 {
		return e.pushAsDeltaKey(key, value)
	}

	return e.pushAsRestartKey(key, value)
}

func trailerLen(nOffsets int) int {
	return (nOffsets * SizeOfRestartKeyOffset) +
		SizeOfRestartCount + SizeOfFooterAndChecksum
}

// Commit serializes the block; a Push that does not fit does it automatically.
func (e *BlockEncoder) Commit() error {
	if e.committed {
		return ErrCommitted
	}
	return e.commit()
}

func (e *BlockEncoder) Bytes() []byte {
	return e.buf
}

func (e *BlockEncoder) KvCount() int {
	return int(e.kvCount)
}

func (e *BlockEncoder) commit() error {
	paddingLen := e.cfg.BlockSize - len(e.buf) - trailerLen(len(e.offsets))
	if paddingLen < 0 {
		panic(fmt.Sprintf("block padding before last section (len %d) cannot be < 0", paddingLen))
	}

	var err error

	e.buf = append(e.buf, make([]byte, paddingLen)...)

	e.buf, err = binary.Append(e.buf, binary.BigEndian, e.offsets)
	if err != nil {
		return fmt.Errorf("write offset: %w", err)
	}

	e.buf, err = binary.Append(e.buf, binary.BigEndian, uint16(len(e.offsets)))
	if err != nil {
		return fmt.Errorf("write restart count: %w", err)
	}

	e.footer.KvCount = uint16(e.kvCount)
	e.buf, err = binary.Append(e.buf, binary.BigEndian, e.footer)
	if err != nil {
		return fmt.Errorf("write footer: %w", err)
	}

	checksum32 := uint32(xxhash.Sum64(e.buf))
	e.buf, err = binary.Append(e.buf, binary.BigEndian, checksum32)
	if err != nil {
		return fmt.Errorf("write checksum: %w", err)
	}

	if len(e.buf) != e.cfg.BlockSize {
		panic(fmt.Sprintf("invalid written block size: %d but should be %d", len(e.buf), e.cfg.BlockSize))
	}

	e.committed = true
	return nil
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

func restartSize(keyLen, valueLen int) int {
	return SizeOfByte + keyLen + VaruintLength(valueLen) + valueLen
}

func (cfg BlockCfg) Fits(keyLen, valueLen int) bool {
	return restartSize(keyLen, valueLen)+trailerLen(1) <= cfg.BlockSize
}

func (e *BlockEncoder) pushAsRestartKey(key, value []byte) error {
	spaceNeeded := restartSize(len(key), len(value))

	if len(e.buf)+spaceNeeded+trailerLen(len(e.offsets)+1) > e.cfg.BlockSize {
		err := e.commit()
		if err != nil {
			return fmt.Errorf("commit error: %w", err)
		}
		return ErrBufferFull
	}

	e.keepLastKey(key)
	e.restartKeysCount++
	e.kvCount++

	offs := uint16(len(e.buf))
	e.offsets = append(e.offsets, offs)

	bufLenBefore := len(e.buf)

	e.buf = append(e.buf, EncodeKeySize(len(key)))

	e.buf = append(e.buf, key...)

	e.buf = binary.AppendUvarint(e.buf, uint64(len(value)))

	e.buf = append(e.buf, value...)

	if len(e.buf)-bufLenBefore != spaceNeeded {
		panic(fmt.Sprintf("Invalid encoder buffer length after pushing restart key. Before %d After %d", bufLenBefore, len(e.buf)))
	}

	return nil
}

func (e *BlockEncoder) pushAsDeltaKey(key, value []byte) error {
	sharedPrefixLen := FindSharedPrefixLen(e.lastKey, key)

	spaceNeeded := 2*SizeOfByte + len(key) - sharedPrefixLen +
		VaruintLength(len(value)) + len(value)

	if len(e.buf)+spaceNeeded+trailerLen(len(e.offsets)) > e.cfg.BlockSize {
		err := e.commit()
		if err != nil {
			return fmt.Errorf("commit error: %w", err)
		}
		return ErrBufferFull
	}

	e.keepLastKey(key)
	e.kvCount++

	bufLenBefore := len(e.buf)

	e.buf = append(e.buf, EncodeKeySize(sharedPrefixLen))

	e.buf = append(e.buf, EncodeKeySize(len(key)-sharedPrefixLen))

	e.buf = append(e.buf, key[sharedPrefixLen:]...)

	e.buf = binary.AppendUvarint(e.buf, uint64(len(value)))

	e.buf = append(e.buf, value...)

	if len(e.buf)-bufLenBefore != spaceNeeded {
		panic(fmt.Sprintf("Invalid encoder buffer length after pushing delta key. Before %d After %d", bufLenBefore, len(e.buf)))
	}

	return nil
}
