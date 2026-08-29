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
	ErrChecksumInvalid = errors.New("checksum mismatch")
)

// Values up to this size are decoded without growing the iterator buffer
const defaultValueCapacity = 512

type BlockIterator struct {
	buf bytes.Reader

	keyPairIdx           int // absolute index, within the block, of the next pair to decode
	skippedKeyPairsCount int // absolute index of the first pair this iterator decodes
	keyPairsInBlockCount int
	restartGroupSize     int

	key   []byte
	value []byte
}

func NewBlockIterator(
	buf []byte,
	skippedKeyPairsCount int,
	keyPairsInBlockCount int,
	restartGroupSize int,
) *BlockIterator {
	it := &BlockIterator{}
	it.reset(buf, skippedKeyPairsCount, keyPairsInBlockCount, restartGroupSize)
	return it
}

// reset re-points the iterator at buf, keeping the key and value buffers so a
// reused iterator decodes without allocating
func (i *BlockIterator) reset(
	buf []byte,
	skippedKeyPairsCount int,
	keyPairsInBlockCount int,
	restartGroupSize int,
) {
	i.buf = *bytes.NewReader(buf)
	i.keyPairIdx = skippedKeyPairsCount
	i.skippedKeyPairsCount = skippedKeyPairsCount
	i.keyPairsInBlockCount = keyPairsInBlockCount
	i.restartGroupSize = restartGroupSize

	if cap(i.key) < MaxKeyLen {
		i.key = make([]byte, MaxKeyLen)
	}
	i.key = i.key[:0]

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

// Forward decodes the next key-value pair, returning io.EOF at the end of the block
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

	i.keyPairIdx++
	return nil
}

func (i *BlockIterator) IsBlockFullyRead() bool {
	return i.keyPairIdx >= i.keyPairsInBlockCount
}

// IsRestartGroupFullyRead tells the end of the starting restart group apart from
// the end of the block; past it the iterator keeps decoding into the next group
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
	// Decode Value Size
	decodedValueLen, err := binary.ReadUvarint(&i.buf)
	if err != nil {
		return fmt.Errorf("reading uvarint length: %w", err)
	}

	// Read Value
	i.growValueIfNeeded(int(decodedValueLen))
	if _, err := io.ReadFull(&i.buf, i.value); err != nil {
		return fmt.Errorf("reading value of %d bytes: %w", decodedValueLen, err)
	}

	return nil
}

func (i *BlockIterator) decodeRestartKey() error {
	// Decode Key Size
	keySizeByte, err := i.buf.ReadByte()
	if err != nil {
		return fmt.Errorf("reading key length: %w", err)
	}
	keySize := DecodeKeySize(keySizeByte)

	// Read Key
	i.key = i.key[:keySize]
	if _, err := io.ReadFull(&i.buf, i.key); err != nil {
		return fmt.Errorf("reading restart key of %d bytes: %w", keySize, err)
	}

	return i.decodeValue()
}

func (i *BlockIterator) decodeDeltaKey() error {
	// Get Shared Prefix Length
	sharedPrefixByte, err := i.buf.ReadByte()
	if err != nil {
		return fmt.Errorf("reading shared prefix length: %w", err)
	}

	// Get Delta Key Length
	deltaKeyLengthByte, err := i.buf.ReadByte()
	if err != nil {
		return fmt.Errorf("reading delta key length: %w", err)
	}

	sharedPrefixLength := DecodeKeySize(sharedPrefixByte)
	keyLength := sharedPrefixLength + DecodeKeySize(deltaKeyLengthByte)
	if keyLength > MaxKeyLen {
		return fmt.Errorf("decoded key length %d exceeds %d", keyLength, MaxKeyLen)
	}

	// Read Delta Key
	i.key = i.key[:keyLength]
	if _, err := io.ReadFull(&i.buf, i.key[sharedPrefixLength:]); err != nil {
		return fmt.Errorf("reading delta key of %d bytes: %w", keyLength-sharedPrefixLength, err)
	}

	return i.decodeValue()
}

type BlockDecoder struct {
	cfg          BlockCfg
	buf          []byte
	initialized  bool
	offsets      []uint16
	footer       BlockFooter
	checksum     uint32
	restartCount uint16
	err          error

	it BlockIterator // Shared by findKey and BlockIter, so neither allocates
}

func NewBlockDecoder(cfg BlockCfg, buf []byte) *BlockDecoder {
	return &BlockDecoder{
		cfg:     cfg,
		buf:     buf,
		offsets: make([]uint16, 0, maxOffsets),
	}
}

// readTrailer deserializes the footer, the restart count and the restart offsets
func (d *BlockDecoder) readTrailer() error {
	if d.buf == nil {
		return ErrBufIsNil
	}
	if len(d.buf) != d.cfg.BlockSize {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrShortBlock, len(d.buf), d.cfg.BlockSize)
	}

	checksumStart := len(d.buf) - SizeOfChecksum
	d.checksum = binary.BigEndian.Uint32(d.buf[checksumStart:])

	footerStart := len(d.buf) - SizeOfFooterAndChecksum
	d.footer = BlockFooter{
		KvCount:   binary.BigEndian.Uint16(d.buf[footerStart:]),
		BlockType: binary.BigEndian.Uint16(d.buf[footerStart+SizeOfUint16:]),
	}

	restartCountStart := footerStart - SizeOfRestartCount
	if restartCountStart < 0 {
		return fmt.Errorf("%w: no room for the restart count", ErrShortBlock)
	}
	d.restartCount = binary.BigEndian.Uint16(d.buf[restartCountStart:])

	offsetsStart := restartCountStart - int(d.restartCount)*SizeOfRestartKeyOffset
	if offsetsStart < 0 {
		return fmt.Errorf("%w: restart count %d does not fit the block", ErrShortBlock, d.restartCount)
	}

	if cap(d.offsets) < int(d.restartCount) {
		d.offsets = make([]uint16, d.restartCount)
	}
	d.offsets = d.offsets[:d.restartCount]
	for n := range d.offsets {
		d.offsets[n] = binary.BigEndian.Uint16(d.buf[offsetsStart+n*SizeOfRestartKeyOffset:])
	}

	return nil
}

func (d *BlockDecoder) init() error {
	if err := d.readTrailer(); err != nil {
		return fmt.Errorf("reading trailer: %w", err)
	}
	if err := d.sanityCheck(); err != nil {
		return fmt.Errorf("sanity check: %w", err)
	}
	d.initialized = true
	return nil
}

// Find returns the value stored under key, or nil if the block has no such key.
// The value aliases a buffer owned by the decoder, so the next Find overwrites
// it: copy it if it has to outlive the call.
func (d *BlockDecoder) Find(key []byte) ([]byte, error) {
	if !d.initialized {
		err := d.init()
		if err != nil {
			return nil, fmt.Errorf("initializing decoder: %w", err)
		}
	}

	return d.findKey(key)
}

func (d *BlockDecoder) findKey(target []byte) ([]byte, error) {
	// Binary Search over Restart Keys
	offsIdx := sort.Search(len(d.offsets), func(n int) bool {
		offs := int(d.offsets[n])
		keySize := DecodeKeySize(d.buf[offs])
		restartKey := d.buf[offs+SizeOfByte : offs+SizeOfByte+keySize]
		return bytes.Compare(restartKey, target) > 0
	}) - 1

	if offsIdx < 0 {
		return nil, nil // Ok, not Found
	}

	skippedKvs := offsIdx * d.cfg.RestartGroupSize
	startOffset := d.offsets[offsIdx]

	it := &d.it
	it.reset(
		d.buf[startOffset:],
		skippedKvs,
		int(d.footer.KvCount),
		d.cfg.RestartGroupSize)

	// Linear search
	for {
		err := it.Forward()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("scanning restart group %d: %w", offsIdx, err)
		}
		if bytes.Equal(it.KeyRef(), target) {
			return it.ValueRef(), nil
		}
		if it.IsRestartGroupFullyRead() {
			break
		}
	}
	return nil, nil
}

func (d *BlockDecoder) Reset(buf []byte) {
	d.buf = buf
	d.offsets = d.offsets[:0]
	d.initialized = false
	d.checksum = 0
	d.restartCount = 0
	d.footer = BlockFooter{}
	d.err = nil
}

func (d *BlockDecoder) KvCount() (int, error) {
	if !d.initialized {
		if err := d.init(); err != nil {
			return 0, fmt.Errorf("initializing decoder: %w", err)
		}
	}
	return int(d.footer.KvCount), nil
}

// BlockIter returns the decoder's own iterator, rewound to the start of the
// block. It is the same iterator Find drives, so a Find, a second BlockIter or
// an All invalidates any iteration already in flight
func (d *BlockDecoder) BlockIter() (*BlockIterator, error) {
	if !d.initialized {
		err := d.init()
		if err != nil {
			return nil, fmt.Errorf("initializing decoder: %w", err)
		}
	}

	d.it.reset(
		d.buf,
		0,
		int(d.footer.KvCount),
		d.cfg.RestartGroupSize,
	)
	return &d.it, nil
}

// All iterates over the whole block; a decoding failure stops it, see Err.
// It borrows the decoder's iterator, so do not call Find while ranging over it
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

func (d *BlockDecoder) sanityCheck() error {
	currentChecksum := uint32(xxhash.Sum64(d.buf[:len(d.buf)-SizeOfChecksum]))
	if currentChecksum != d.checksum {
		return fmt.Errorf("%w: computed %d, stored %d", ErrChecksumInvalid, currentChecksum, d.checksum)
	}
	return nil
}
