package block

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"unsafe"

	"github.com/cespare/xxhash"
	"golang.org/x/exp/constraints"
)

// Constants
const MaxKeyLen = 255
const MinKeyLen = 1

var (
	ErrCommitted     = errors.New("block encoder is already committed")
	ErrInvalidKeyLen = fmt.Errorf("invalid key size: it should be between %d and %d", MinKeyLen, MaxKeyLen)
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
	offsetBufInitialCapacity = MaxKeyLen * 2 // The capacity is arbitrary, should fit most use cases without reallocation
)

// Encoders
type BlockCfg struct {
	BlockSize        int
	RestartGroupSize int // Must be a power of 2
}

func DefaultBlockCfg() BlockCfg {
	return BlockCfg{
		BlockSize:        4 * 1024,
		RestartGroupSize: 16,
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

// Reset brings the BlockEncoder back to the original state
// It is useful for avoiding slice reallocations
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

// commit serializes the offset lookup-section and the footer
func (e *BlockEncoder) commit() error {
	// Layout at the end of the block is
	//
	// ...
	// [ Restart Offset 1 (2B) ]
	// [ Restart Offset 0 (2B) ]
	// [ Restart Offset   (2B) ]
	// [ Restart Offset M (2B) ]
	// [ Restart Count    (2B) ]
	// [ Footer Metadata  (4B) ]
	// [ Checksum 		  (4B) ]

	lastSectionLen :=
		(len(e.offsets) * SizeOfUint16) + // Restart Offsets
			SizeOfUint16 + // Restart count
			SizeOfFooter // Footer size

	paddingLen := e.cfg.BlockSize - lastSectionLen
	if paddingLen < 0 {
		panic(fmt.Sprintf("block padding before last section (len %d) cannot be < 0", paddingLen))
	}

	var err error

	// Write padding
	e.buf = append(e.buf, make([]byte, paddingLen)...)

	// Write restart offsets
	e.buf, err = binary.Append(e.buf, binary.BigEndian, e.offsets)
	if err != nil {
		return fmt.Errorf("write offset: %w", err)
	}

	// Write restart count
	e.buf, err = binary.Append(e.buf, binary.BigEndian, uint16(len(e.offsets)))
	if err != nil {
		return fmt.Errorf("write restart count: %w", err)
	}

	// Prepare & Write Footer
	e.footer.KvCount = uint16(e.kvCount)
	e.buf, err = binary.Append(e.buf, binary.BigEndian, e.footer)
	if err != nil {
		return fmt.Errorf("write footer: %w", err)
	}

	// Prepare & Write Checksum
	checksum32 := uint32(xxhash.Sum64(e.buf))
	e.buf, err = binary.Append(e.buf, binary.BigEndian, checksum32)
	if err != nil {
		return fmt.Errorf("write checksum: %w", err)
	}

	// Final size check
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
	// The correctness of Encode/DecodeKeySize is strictly dependent on Min and Max Key len
	return uint8(v)
}

func DecodeKeySize(v byte) int {
	// The correctness of Encode/DecodeKeySize is strictly dependent on Min and Max Key len
	return int(v)
}

func FindSharedPrefixLen(a, b []byte) int {
	minLen := min(min(len(a), len(b)), MaxKeyLen-1)

	var i = 0

	for i < minLen && a[i] == b[i] {
		i++
	}

	return i
}

func (e *BlockEncoder) pushAsRestartKey(key, value []byte) error {
	spaceNeeded :=
		SizeOfByte + // Key length field
			len(key) + // Actual key
			VaruintLength(len(value)) + // Value length field
			len(value) // Actual value

	if len(e.buf)+spaceNeeded+int(SizeOfRestartKeyOffsets) > e.cfg.BlockSize {
		err := e.commit()
		if err != nil {
			return fmt.Errorf("commit error: %w", err)
		}
		return ErrBufferFull
	}

	// Update encoder state
	e.keepLastKey(key)
	e.restartKeysCount++
	e.kvCount++

	// Update restart key offset vec
	offs := uint16(len(e.buf))
	e.offsets = append(e.offsets, offs)

	bufLenBefore := len(e.buf)
	var err error

	// Write Key Length // TODO: single bytes don't need append
	e.buf, err = binary.Append(
		e.buf,
		binary.BigEndian,
		EncodeKeySize(len(key))) // Encode key length field
	if err != nil {
		return fmt.Errorf("write key len: %w", err)
	}

	// Write Key
	e.buf = append(e.buf, key...)

	// Write Value Length (Varint)
	e.buf = binary.AppendUvarint(e.buf, uint64(len(value)))

	// Write Value
	e.buf = append(e.buf, value...)

	// Check for length invariant
	if len(e.buf) != bufLenBefore {
		panic(fmt.Sprintf("Invalid encoder buffer length after pushing restart key. Before %d After %d", bufLenBefore, len(e.buf)))
	}

	return nil
}

func (e *BlockEncoder) pushAsDeltaKey(key, value []byte) error {
	sharedPrefixLen := FindSharedPrefixLen(e.lastKey, key)

	spaceNeeded :=
		SizeOfByte + // Shared Prefix Length
			SizeOfByte + // Prefix-Compressed Key Length
			len(key) - sharedPrefixLen + // Prefix-Compressed Key
			VaruintLength(len(value)) + // Value length
			len(value) // Actual value

	if len(e.buf)+spaceNeeded > e.cfg.BlockSize {
		err := e.commit()
		if err != nil {
			return fmt.Errorf("commit error: %w", err)
		}
		return ErrBufferFull
	}

	// Updates encoder state
	e.keepLastKey(key)
	e.restartKeysCount++
	e.kvCount++

	bufLenBefore := len(e.buf)
	var err error

	// Write Shared Prefix Length
	e.buf, err = binary.Append(e.buf, binary.BigEndian, sharedPrefixLen)
	if err != nil {
		return fmt.Errorf("write shared prefix: %w", err)
	}

	// Write Compressed Key Length
	compressedLen := EncodeKeySize(len(key) - sharedPrefixLen)
	e.buf, err = binary.Append(e.buf, binary.BigEndian, compressedLen)
	if err != nil {
		return fmt.Errorf("write compressed key len: %w", err)
	}

	// Write Key
	e.buf = append(e.buf, key...)

	// Write Value Length
	e.buf = binary.AppendUvarint(e.buf, uint64(len(value)))

	// Write Value
	e.buf = append(e.buf, value...)

	if len(e.buf)-bufLenBefore != spaceNeeded {
		panic(fmt.Sprintf("Invalid encoder buffer length after pushing delta key. Before %d After %d", bufLenBefore, len(e.buf)))
	}

	return nil
}
