package block

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"sort"
	"unsafe"

	"github.com/cespare/xxhash"
)

const (
	maxOffsets = 32
)

var (
	ErrBufIsNil = errors.New("buffer is nil")
)

type BlockIterator struct {
	buf bytes.Buffer

	keyPairIdx           int
	skippedKeyPairsCount int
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
	return &BlockIterator{
		buf:                  *bytes.NewBuffer(buf),
		skippedKeyPairsCount: skippedKeyPairsCount,
		keyPairsInBlockCount: keyPairsInBlockCount,
		restartGroupSize:     restartGroupSize,
		key:                  make([]byte, MaxKeyLen),
	}
}

func (i *BlockIterator) KeyRef() []byte {
	return i.key
}

func (i *BlockIterator) ValueRef() []byte {
	return i.value
}

func (i *BlockIterator) Forward() error {
	currIdx := i.keyPairIdx
	i.keyPairIdx++

	if currIdx >= i.keyPairsInBlockCount {
		return io.EOF
	}

	if currIdx&(i.restartGroupSize-1) > 0 {
		return i.decodeDeltaKey()
	}

	return i.decodeRestartKey()
}

func (i *BlockIterator) IsBlockFullyRead() bool {
	return i.keyPairIdx > i.keyPairsInBlockCount
}

func (i *BlockIterator) IsRestartGroupFullyRead() bool {
	return i.keyPairIdx > (i.skippedKeyPairsCount+i.restartGroupSize) ||
		i.IsBlockFullyRead()
}

func (i *BlockIterator) growValueIfNeeded(n int) {
	if i.value == nil {
		i.value = make([]byte, n)
		return
	}
	if cap(i.value) >= n {
		i.value = i.value[:n]
		return
	}
	i.value = make([]byte, n)
}

func (i *BlockIterator) decodeRestartKey() error {
	// Decode Key Size
	var keySizeByte byte
	if err := binary.Read(&i.buf, binary.BigEndian, keySizeByte); err != nil {
		return fmt.Errorf("reading length: %w", err)
	}
	keySize := DecodeKeySize(keySizeByte)

	// Read Key
	i.key = i.key[:keySize]
	n, err := i.buf.Read(i.key)
	if err != nil {
		return fmt.Errorf("reading restart key: %w", err)
	}
	if n != keySize {
		return fmt.Errorf("reading restart key expected %d bytes but read %d", keySize, n)
	}

	// Decode Value Size
	decodedValueLen, err := binary.ReadUvarint(&i.buf)
	if err != nil {
		return fmt.Errorf("reading uvarint length: %w", err)
	}

	// Read Value
	i.growValueIfNeeded(int(decodedValueLen))
	n, err = i.buf.Read(i.value)
	if err != nil {
		return fmt.Errorf("reading value: %w", err)
	}
	if n != int(decodedValueLen) {
		return fmt.Errorf("reading value expected %d bytes but read %d", n, decodedValueLen)
	}

	return nil
}

func (i *BlockIterator) decodeDeltaKey() error {
	// Get Shared Prefix Length
	var sharedPrefixByte byte
	if err := binary.Read(&i.buf, binary.BigEndian, sharedPrefixByte); err != nil {
		return fmt.Errorf("reading shared prefix: %w", err)
	}

	// Get Delta Key Length
	var deltaKeyLengthByte byte
	if err := binary.Read(&i.buf, binary.BigEndian, sharedPrefixByte); err != nil {
		return fmt.Errorf("reading delta key: %w", err)
	}

	sharedPrefixLength := int(sharedPrefixByte)
	keyLength := int(sharedPrefixByte) + DecodeKeySize(deltaKeyLengthByte)

	// Read Delta Key
	n, err := i.buf.Read(i.key[sharedPrefixLength:keyLength])
	if err != nil {
		return fmt.Errorf("reading key: %w", err)
	}
	if n != keyLength {
		return fmt.Errorf("reading key expected %d bytes but read %d", keyLength, n)
	}
	i.key = i.key[:keyLength]
	return nil
}

type BlockDecoder struct {
	cfg         BlockCfg
	buf         []byte
	initialized bool
	offsets     []uint16
	footer      BlockFooter
	checksum    uint32
}

func (d *BlockDecoder) readFooterAndChecksum() error {
	if d.buf == nil {
		return ErrBufIsNil
	}

	var fullFooter struct {
		footer   BlockFooter
		checksum uint32
	}

	const sizeOfFullFooter = int(unsafe.Sizeof(fullFooter))
	fullFooterBinary := d.buf[len(d.buf)-sizeOfFullFooter:]
	n, err := binary.Decode(fullFooterBinary, binary.BigEndian, &fullFooter)
	if err != nil {
		return err
	}
	if n != sizeOfFullFooter {
		return fmt.Errorf("reading footer expected %d bytes but read %d", sizeOfFullFooter, n)
	}

	d.footer = fullFooter.footer
	d.checksum = fullFooter.checksum
	return nil
}

func NewBlockDecoder(cfg BlockCfg, buf []byte) *BlockDecoder {
	return &BlockDecoder{
		cfg:     cfg,
		buf:     buf,
		offsets: make([]uint16, 0, maxOffsets),
	}
}

func (d *BlockDecoder) init() error {
	if err := d.readFooterAndChecksum(); err != nil {
		return fmt.Errorf("reading footer and checksum: %w", err)
	}
	if err := d.sanityCheck(); err != nil {
		return fmt.Errorf("sanity check: %w", err)
	}
	d.initialized = true
	return nil
}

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
	restartCountEnd := len(d.buf) - SizeOfFooterAndChecksum
	restartCountStart := restartCountEnd - SizeOfRestartCount
	restartCountBuf := d.buf[restartCountStart:restartCountEnd]
	var restartCount uint16
	n, err := binary.Decode(restartCountBuf, binary.BigEndian, &restartCount)
	if err != nil {
		return nil, fmt.Errorf("reading restart count: %w", err)
	}
	if n != SizeOfRestartCount {
		return nil, fmt.Errorf("reading restart count expected %d bytes but read %d", SizeOfRestartCount, n)
	}

	if restartCount > maxOffsets {
		panic(fmt.Sprintf("restart count %d exceeds max offsets %d", restartCount, maxOffsets))
	}

	d.offsets = d.offsets[:restartCount]
	offsetsStart := restartCountStart - int(restartCount)*SizeOfUint16
	offsetsBuf := d.buf[offsetsStart:restartCountStart]
	n, err = binary.Decode(offsetsBuf, binary.BigEndian, d.offsets)
	if err != nil {
		return nil, fmt.Errorf("reading restart offsets: %w", err)
	}
	if n != int(restartCount)*SizeOfUint16 {
		return nil, fmt.Errorf("reading restart offsets expected %d bytes but read %d", int(restartCount)*SizeOfUint16, n)
	}

	// Binary Search over Restart Keys
	var keyBuf []byte
	offsIdx := sort.Search(len(d.offsets), func(n int) bool {
		offs := int(d.offsets[n])
		keySize := DecodeKeySize(d.buf[offs])
		keyBuf = d.buf[offs+1 : offs+1+keySize]
		return bytes.Compare(keyBuf, target) > 0
	}) - 1

	if offsIdx == -1 {
		return nil, nil // Ok, not Found
	}

	skippedKvs := (offsIdx + 1) * d.cfg.RestartGroupSize
	startOffset := offsetsBuf[offsIdx]

	it := *NewBlockIterator(
		d.buf[startOffset:],
		skippedKvs,
		int(d.footer.KvCount),
		d.cfg.RestartGroupSize)

	// Linear search
	for {
		err = it.Forward()
		if err != nil {
			return nil, err
		}
		if bytes.Equal(it.KeyRef(), target) {
			return append(make([]byte, 0), it.ValueRef()...), nil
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
	d.footer = BlockFooter{}
}

func (d *BlockDecoder) BlockIter() (*BlockIterator, error) {
	if !d.initialized {
		err := d.init()
		if err != nil {
			return nil, fmt.Errorf("initializing decoder: %w", err)
		}
	}

	return NewBlockIterator(
		d.buf,
		0,
		int(d.footer.KvCount),
		d.cfg.RestartGroupSize,
	), nil
}

func (d *BlockDecoder) All() (iter.Seq2[[]byte, []byte], error) {
	it, err := d.BlockIter()
	if err != nil {
		return nil, err
	}

	return func(yield func(k []byte, v []byte) bool) {
		for {
			err := it.Forward()
			if err != nil {
				panic(fmt.Errorf("decoder iterator: %w", err))
			}
			if it.IsBlockFullyRead() {
				return
			}
			if !yield(it.KeyRef(), it.ValueRef()) {
				return
			}
		}
	}, nil
}

func (d *BlockDecoder) sanityCheck() error {
	currentChecksum := uint32(xxhash.Sum64(d.buf[:len(d.buf)-SizeOfChecksum]))
	if currentChecksum != d.checksum {
		return fmt.Errorf("checksum mismatch")
	}
	return nil
}
