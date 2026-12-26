package block

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"sort"

	"github.com/cespare/xxhash"
)

const (
	maxOffsets = 32
)

var (
	ErrBufIsNil        = errors.New("buffer is nil")
	ErrShortBlock      = errors.New("buffer is not a whole block")
	ErrInvalidTrailer  = errors.New("invalid block trailer")
	ErrChecksumInvalid = errors.New("checksum mismatch")
)

const defaultValueCapacity = 512

type BlockIterator struct {
	buf       bytes.Reader
	blockType BlockType

	keyPairIdx           int
	skippedKeyPairsCount int
	keyPairsInBlockCount int
	restartGroupSize     int

	key   []byte
	value []byte
}

// NewBlockIterator reads raw data entries starting at a restart point.
// Use BlockDecoder.BlockIter for automatic format detection from a trailer.
func NewBlockIterator(
	buf []byte,
	skippedKeyPairsCount int,
	keyPairsInBlockCount int,
	restartGroupSize int,
) *BlockIterator {
	it := &BlockIterator{}
	it.reset(buf, skippedKeyPairsCount, keyPairsInBlockCount, restartGroupSize, BlockTypeData)
	return it
}

func (i *BlockIterator) reset(
	buf []byte,
	skippedKeyPairsCount int,
	keyPairsInBlockCount int,
	restartGroupSize int,
	blockType BlockType,
) {
	i.buf = *bytes.NewReader(buf)
	i.blockType = blockType
	i.keyPairIdx = skippedKeyPairsCount
	i.skippedKeyPairsCount = skippedKeyPairsCount
	i.keyPairsInBlockCount = keyPairsInBlockCount
	i.restartGroupSize = restartGroupSize

	if cap(i.key) < MaxKeyLen {
		i.key = make([]byte, MaxKeyLen)
	}
	i.key = i.key[:0]

	if blockType == BlockTypeIndex {
		i.value = []byte{}
		return
	}
	if cap(i.value) < defaultValueCapacity {
		i.value = make([]byte, 0, defaultValueCapacity)
	}
	i.value = i.value[:0]
}

func (i *BlockIterator) KeyRef() []byte {
	return i.key
}

func (i *BlockIterator) ValueRef() []byte {
	return i.value
}

// Forward decodes the next key-value pair, returning io.EOF at the end of the
// block. It overwrites what KeyRef and ValueRef returned.
func (i *BlockIterator) Forward() error {
	if i.keyPairIdx >= i.keyPairsInBlockCount {
		return io.EOF
	}

	var err error
	if i.keyPairIdx&(i.restartGroupSize-1) > 0 {
		err = i.decodeDeltaKey()
	} else {
		err = i.decodeRestartKey()
	}
	if err != nil {
		return err
	}
	if i.blockType == BlockTypeData {
		if err := i.decodeValue(); err != nil {
			return err
		}
	}

	i.keyPairIdx++
	return nil
}

func (i *BlockIterator) IsBlockFullyRead() bool {
	return i.keyPairIdx >= i.keyPairsInBlockCount
}

// IsRestartGroupFullyRead tells the end of the starting restart group apart
// from the end of the block; past it the iterator decodes into the next group.
func (i *BlockIterator) IsRestartGroupFullyRead() bool {
	return i.keyPairIdx-i.skippedKeyPairsCount >= i.restartGroupSize ||
		i.IsBlockFullyRead()
}

func (i *BlockIterator) growValueIfNeeded(n int) {
	if cap(i.value) >= n {
		i.value = i.value[:n]
		return
	}
	i.value = make([]byte, n)
}

func (i *BlockIterator) decodeValue() error {
	if i.buf.Len() == 0 {
		return io.ErrUnexpectedEOF
	}
	decodedValueLen, err := binary.ReadUvarint(&i.buf)
	if err != nil {
		return fmt.Errorf("reading uvarint length: %w", err)
	}

	if decodedValueLen > uint64(i.buf.Len()) {
		return fmt.Errorf("reading value of %d bytes: %w", decodedValueLen, io.ErrUnexpectedEOF)
	}
	i.growValueIfNeeded(int(decodedValueLen))
	if _, err := io.ReadFull(&i.buf, i.value); err != nil {
		return fmt.Errorf("reading value of %d bytes: %w", decodedValueLen, err)
	}

	return nil
}

func (i *BlockIterator) decodeRestartKey() error {
	keySizeByte, err := i.buf.ReadByte()
	if err != nil {
		return io.ErrUnexpectedEOF
	}
	keySize := DecodeKeySize(keySizeByte)
	if keySize < MinKeyLen {
		return ErrInvalidKeyLen
	}

	i.key = i.key[:keySize]
	if n, _ := i.buf.Read(i.key); n != keySize {
		return io.ErrUnexpectedEOF
	}

	return nil
}

func (i *BlockIterator) decodeDeltaKey() error {
	sharedPrefixByte, err := i.buf.ReadByte()
	if err != nil {
		return io.ErrUnexpectedEOF
	}

	deltaKeyLengthByte, err := i.buf.ReadByte()
	if err != nil {
		return io.ErrUnexpectedEOF
	}

	sharedPrefixLength := DecodeKeySize(sharedPrefixByte)
	keyLength := sharedPrefixLength + DecodeKeySize(deltaKeyLengthByte)
	if sharedPrefixLength > len(i.key) || keyLength < MinKeyLen || keyLength > MaxKeyLen {
		return ErrInvalidKeyLen
	}

	i.key = i.key[:keyLength]
	if n, _ := i.buf.Read(i.key[sharedPrefixLength:]); n != keyLength-sharedPrefixLength {
		return io.ErrUnexpectedEOF
	}

	return nil
}

type BlockDecoder struct {
	cfg         BlockCfg
	buf         []byte
	initialized bool
	offsets     []uint32
	footer      BlockFooter
	err         error

	it BlockIterator
}

func NewBlockDecoder(cfg BlockCfg, buf []byte) *BlockDecoder {
	return &BlockDecoder{
		cfg:     cfg,
		buf:     buf,
		offsets: make([]uint32, 0, maxOffsets),
	}
}

func (cfg BlockCfg) readIndex(buf []byte) uint32 {
	if cfg.indexWidth() == SizeOfUint16 {
		return uint32(binary.BigEndian.Uint16(buf))
	}
	return binary.BigEndian.Uint32(buf)
}

func (cfg BlockCfg) readCounts(buf []byte) (restarts, entries uint32) {
	counts := buf[len(buf)-cfg.trailerLen(0):]
	return cfg.readIndex(counts), cfg.readIndex(counts[cfg.indexWidth():])
}

func (cfg BlockCfg) checkTrailer(buf []byte) (BlockFooter, int, error) {
	if err := cfg.Validate(); err != nil {
		return BlockFooter{}, 0, err
	}
	if buf == nil {
		return BlockFooter{}, 0, ErrBufIsNil
	}
	if len(buf) != cfg.BlockSize {
		return BlockFooter{}, 0, fmt.Errorf("%w: got %d bytes, want %d", ErrShortBlock, len(buf), cfg.BlockSize)
	}

	checksumStart := len(buf) - SizeOfChecksum
	stored := binary.BigEndian.Uint32(buf[checksumStart:])
	if computed := uint32(xxhash.Sum64(buf[:checksumStart])); computed != stored {
		return BlockFooter{}, 0, fmt.Errorf("%w: computed %d, stored %d", ErrChecksumInvalid, computed, stored)
	}

	restarts, entries := cfg.readCounts(buf)
	if restarts > uint32((len(buf)-cfg.trailerLen(0))/cfg.indexWidth()) {
		return BlockFooter{}, 0, ErrInvalidTrailer
	}
	t := BlockType(binary.BigEndian.Uint16(buf[checksumStart-SizeOfUint16:]))
	if t != BlockTypeData && t != BlockTypeIndex {
		return BlockFooter{}, 0, ErrInvalidTrailer
	}
	offsetsStart := len(buf) - cfg.trailerLen(int(restarts))
	if entries > uint32(offsetsStart/t.restartSize(MinKeyLen, 0)) {
		return BlockFooter{}, 0, ErrInvalidTrailer
	}
	expected := 0
	if entries > 0 {
		expected = 1 + int(entries-1)/cfg.RestartGroupSize
	}
	if int(restarts) != expected {
		return BlockFooter{}, 0, ErrInvalidTrailer
	}
	return BlockFooter{KvCount: entries, BlockType: t}, expected, nil
}

func (d *BlockDecoder) entries() []byte {
	return d.buf[:len(d.buf)-d.cfg.trailerLen(len(d.offsets))]
}

func (d *BlockDecoder) init() error {
	footer, expected, err := d.cfg.checkTrailer(d.buf)
	if err != nil {
		return err
	}
	d.footer = footer
	width := d.cfg.indexWidth()
	offsetsStart := len(d.buf) - d.cfg.trailerLen(expected)

	if cap(d.offsets) < expected {
		d.offsets = make([]uint32, expected)
	}
	d.offsets = d.offsets[:expected]
	for n := range d.offsets {
		offset := d.cfg.readIndex(d.buf[offsetsStart+n*width:])
		if offset >= uint32(offsetsStart) || (n == 0 && offset != 0) || (n > 0 && offset <= d.offsets[n-1]) {
			return ErrInvalidTrailer
		}
		keySize := DecodeKeySize(d.buf[offset])
		if keySize < MinKeyLen || footer.BlockType.restartSize(keySize, 0) > offsetsStart-int(offset) {
			return ErrInvalidTrailer
		}
		d.offsets[n] = offset
	}
	d.initialized = true
	return nil
}

// Find returns the value stored under key, or nil if the block has no such key.
// A matching index key returns a non-nil empty slice.
// The value borrows the decoder's iterator storage until its next use.
func (d *BlockDecoder) Find(key []byte) ([]byte, error) {
	_, found, err := d.seek(key, true)
	if !found {
		return nil, err
	}
	return d.it.ValueRef(), nil
}

// SeekGE positions the shared iterator on the first key at or above target
// in a block of strictly increasing keys. The ordinal is zero-based. If no
// key qualifies, it returns a nil iterator, the entry count and found=false.
// A subsequent Find, SeekGE, BlockIter or All invalidates the iterator.
func (d *BlockDecoder) SeekGE(target []byte) (it *BlockIterator, ordinal int, found bool, err error) {
	ordinal, found, err = d.seek(target, false)
	if !found {
		return nil, ordinal, false, err
	}
	return &d.it, ordinal, true, nil
}

func restartKey(buf []byte, offset int) []byte {
	start := offset + SizeOfByte
	return buf[start : start+DecodeKeySize(buf[offset])]
}

func (d *BlockDecoder) seek(target []byte, exact bool) (int, bool, error) {
	count, err := d.KvCount()
	if err != nil || count == 0 {
		return 0, false, err
	}

	offsIdx := sort.Search(len(d.offsets), func(n int) bool {
		return bytes.Compare(restartKey(d.buf, int(d.offsets[n])), target) > 0
	}) - 1

	if offsIdx < 0 {
		if exact {
			return 0, false, nil
		}
		offsIdx = 0
	}

	skippedKvs := offsIdx * d.cfg.RestartGroupSize
	startOffset := d.offsets[offsIdx]

	it := &d.it
	it.reset(
		d.entries()[startOffset:],
		skippedKvs,
		count,
		d.cfg.RestartGroupSize,
		d.footer.BlockType,
	)

	for !it.IsBlockFullyRead() {
		if err := it.Forward(); err != nil {
			return 0, false, fmt.Errorf("scanning restart group %d: %w", offsIdx, err)
		}
		if cmp := bytes.Compare(it.KeyRef(), target); cmp >= 0 {
			return it.keyPairIdx - 1, !exact || cmp == 0, nil
		}
		if exact && it.IsRestartGroupFullyRead() {
			break
		}
	}
	return count, false, nil
}

// ResetWithConfig reuses the decoder for a new block and its settings.
// It also initializes a zero-value decoder.
func (d *BlockDecoder) ResetWithConfig(cfg BlockCfg, buf []byte) {
	d.cfg = cfg
	d.Reset(buf)
}

func (d *BlockDecoder) Reset(buf []byte) {
	d.buf = buf
	d.offsets = d.offsets[:0]
	d.initialized = false
	d.footer = BlockFooter{}
	d.err = nil
}

// Footer returns the block type and entry count after checking the checksum
// and restart offsets.
func (d *BlockDecoder) Footer() (BlockFooter, error) {
	if !d.initialized {
		if err := d.init(); err != nil {
			return BlockFooter{}, fmt.Errorf("initializing decoder: %w", err)
		}
	}
	return d.footer, nil
}

func (d *BlockDecoder) KvCount() (int, error) {
	footer, err := d.Footer()
	return int(footer.KvCount), err
}

// BlockIter returns the decoder's own iterator, rewound to the start of the
// block. It is the shared iterator, so a Find, SeekGE, a second BlockIter or
// an All invalidates any iteration already in flight.
func (d *BlockDecoder) BlockIter() (*BlockIterator, error) {
	if _, err := d.Footer(); err != nil {
		return nil, err
	}

	d.it.reset(
		d.entries(),
		0,
		int(d.footer.KvCount),
		d.cfg.RestartGroupSize,
		d.footer.BlockType,
	)
	return &d.it, nil
}

// All iterates over the whole block; a decoding failure stops it, see Err. It
// borrows the decoder's iterator, so do not call Find or SeekGE while ranging over it.
func (d *BlockDecoder) All() (iter.Seq2[[]byte, []byte], error) {
	it, err := d.BlockIter()
	if err != nil {
		return nil, err
	}

	return func(yield func(k []byte, v []byte) bool) {
		for {
			err := it.Forward()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					d.err = fmt.Errorf("decoder iterator: %w", err)
				}
				return
			}
			if !yield(it.KeyRef(), it.ValueRef()) {
				return
			}
		}
	}, nil
}

func (d *BlockDecoder) Err() error {
	return d.err
}
