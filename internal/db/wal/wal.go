// Package wal implements the write-ahead log: a set of pre-allocated,
// append-only files, one per writer thread, holding checksummed key-value
// entries until they are folded into an SST.
//
// Only the write path is implemented so far: replay, fsync and the
// fsync-interval bookkeeping are still missing.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"unsafe"

	"hedgedb/go/internal/db/keys"

	"github.com/cespare/xxhash"
)

// FilePrefix names every file this package writes; a WAL file is
// "<FilePrefix>.<threadIdx>.<slotIdx>"
const FilePrefix = "log"

// MaxValueLen is dictated by the 2-byte value length field of an entry
const MaxValueLen = math.MaxUint16

// Sizes of the fixed-width fields of an entry
const (
	SizeOfSeqNr    = int(unsafe.Sizeof(uint64(0)))
	SizeOfKeyLen   = int(unsafe.Sizeof(byte(0)))
	SizeOfValueLen = int(unsafe.Sizeof(uint16(0)))
	SizeOfChecksum = int(unsafe.Sizeof(uint32(0)))

	// EntryOverhead is what an entry costs on top of its key and value
	EntryOverhead = SizeOfSeqNr + SizeOfKeyLen + SizeOfValueLen + SizeOfChecksum
)

// defaultEntryBufCap sizes a writer's assembly buffer for the entries it is
// expected to see; a larger entry grows the buffer once and it stays grown
const defaultEntryBufCap = EntryOverhead + keys.MaxKeyLen + 1024

var (
	ErrInvalidBasePath  = errors.New("base path is empty")
	ErrInvalidNThreads  = errors.New("number of threads must be at least 1")
	ErrInvalidSizeHint  = errors.New("file size hint cannot be negative")
	ErrInvalidThreadIdx = errors.New("thread index out of range")
	ErrValueTooLarge    = fmt.Errorf("invalid value size: it should be at most %d", MaxValueLen)
	ErrSeqNrOverflow    = errors.New("sequence number overflows the encoded sequence number")
	ErrClosed           = errors.New("wal is closed")
)

type Config struct {
	BasePath     string // Directory holding the log files; created if missing
	SlotIdx      int    // This WAL's slot, part of every filename
	NThreads     int    // One file per writer thread
	FileSizeHint int64  // Bytes pre-allocated per file; 0 disables pre-allocation
}

const cacheLineSize = 64

// walFileState is the per-writer state; walFile pads it so that two writers
// appending to two different files never share a cache line, the way the C++
// pads its aligned_counter
type walFileState struct {
	f            *os.File
	buf          []byte // Assembly buffer, one whole entry, refilled per append
	bytesWritten uint64
}

type walFile struct {
	walFileState
	_ [walFilePadding]byte
}

// A writer gets two cache lines even though its state now fits in one: Go does
// not align slice elements to a cache line, so only the padding guarantees that
// two live states never land on the same one. Deriving the padding from the
// state means it cannot drift, and a state that outgrows the two lines fails to
// compile on a negative array length
const walFilePadding = 2*cacheLineSize - unsafe.Sizeof(walFileState{})

// WAL is a set of pre-allocated log files, one per writer thread. A single
// file is written by a single thread at a time
type WAL struct {
	cfg   Config
	files []walFile
}

// FileName is the name of the log file thread threadIdx writes in slot slotIdx
func FileName(threadIdx, slotIdx int) string {
	return fmt.Sprintf("%s.%d.%d", FilePrefix, threadIdx, slotIdx)
}

// EntryLen is the on-disk size of an entry holding a key and a value of the
// given lengths
func EntryLen(keyLen, valueLen int) int {
	return EntryOverhead + keyLen + valueLen
}

// New opens (creating them if needed) the NThreads log files of one slot,
// pre-allocating each to FileSizeHint bytes
func New(cfg Config) (*WAL, error) {
	if cfg.BasePath == "" {
		return nil, ErrInvalidBasePath
	}
	if cfg.NThreads < 1 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidNThreads, cfg.NThreads)
	}
	if cfg.FileSizeHint < 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidSizeHint, cfg.FileSizeHint)
	}

	if err := os.MkdirAll(cfg.BasePath, 0o755); err != nil {
		return nil, fmt.Errorf("creating wal directory %q: %w", cfg.BasePath, err)
	}

	w := &WAL{
		cfg:   cfg,
		files: make([]walFile, cfg.NThreads),
	}

	for i := range w.files {
		path := filepath.Join(cfg.BasePath, FileName(i, cfg.SlotIdx))

		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
		if err != nil {
			w.closeOpened(i)
			return nil, fmt.Errorf("opening wal file %q: %w", path, err)
		}

		if err := preallocate(f, cfg.FileSizeHint); err != nil {
			f.Close()
			w.closeOpened(i)
			return nil, fmt.Errorf("pre-allocating wal file %q: %w", path, err)
		}

		// The WAL is written and never read back until replay, so keeping its
		// pages around only evicts something more useful
		dropPageCache(f)

		w.files[i].walFileState = newWalFileState(f)
	}

	return w, nil
}

func newWalFileState(f *os.File) walFileState {
	return walFileState{
		f:   f,
		buf: make([]byte, 0, defaultEntryBufCap),
	}
}

// closeOpened closes the first n files, used to unwind a partial New
func (w *WAL) closeOpened(n int) {
	for i := range n {
		if w.files[i].f != nil {
			w.files[i].f.Close()
		}
	}
}

// Append writes one entry to the log file of thread threadIdx.
//
// It is safe for concurrent use only when every goroutine passes a distinct
// threadIdx: one file, one writer
func (w *WAL) Append(threadIdx int, seqNr uint64, key, value []byte) error {
	if threadIdx < 0 || threadIdx >= len(w.files) {
		return fmt.Errorf("%w: got %d, have %d files", ErrInvalidThreadIdx, threadIdx, len(w.files))
	}
	if len(key) < keys.MinKeyLen || len(key) > keys.MaxKeyLen {
		return keys.ErrInvalidKeyLen
	}
	if len(value) > MaxValueLen {
		return fmt.Errorf("%w: got %d", ErrValueTooLarge, len(value))
	}
	if seqNr == math.MaxUint64 {
		return ErrSeqNrOverflow
	}

	wf := &w.files[threadIdx]
	if wf.f == nil {
		return ErrClosed
	}

	entry := wf.encodeEntry(seqNr, key, value)

	// One Write on an O_APPEND descriptor lands as one atomic append, which is
	// what keeps a concurrently written log file parseable
	n, err := wf.f.Write(entry)
	if err != nil {
		return fmt.Errorf("writing entry to wal file %d: %w", threadIdx, err)
	}
	if want := EntryLen(len(key), len(value)); n != want {
		return fmt.Errorf("partial write to wal file %d: %d != %d", threadIdx, n, want)
	}

	wf.bytesWritten += uint64(n)
	return nil
}

// encodeEntry serializes one entry into the writer's buffer:
//
//	[ seq_nr + 1 (8B) | key len (1B) ] [ key ]
//	[ value len  (2B) ] [ value ] [ checksum (4B) ]
//
// all integers big-endian, the checksum being the low 32 bits of the xxhash of
// everything before it. The returned slice aliases the buffer and is valid
// until the next call for this writer
func (wf *walFile) encodeEntry(seqNr uint64, key, value []byte) []byte {
	if n := EntryLen(len(key), len(value)); cap(wf.buf) < n {
		wf.buf = make([]byte, 0, n)
	}

	buf := wf.buf[:0]
	buf = binary.BigEndian.AppendUint64(buf, encodeSeqNr(seqNr))
	buf = append(buf, keys.EncodeKeySize(len(key)))
	buf = append(buf, key...)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(value)))
	buf = append(buf, value...)

	// The entry is contiguous, so the checksum is a one-shot hash of it
	buf = binary.BigEndian.AppendUint32(buf, uint32(xxhash.Sum64(buf)))

	wf.buf = buf
	return buf
}

// BytesWritten reports how much thread threadIdx has appended since the WAL was
// opened or last Reset. It is what the fsync interval will key off
func (w *WAL) BytesWritten(threadIdx int) (uint64, error) {
	if threadIdx < 0 || threadIdx >= len(w.files) {
		return 0, fmt.Errorf("%w: got %d, have %d files", ErrInvalidThreadIdx, threadIdx, len(w.files))
	}
	return w.files[threadIdx].bytesWritten, nil
}

// Reset empties every log file and re-arms its pre-allocation, so the WAL can
// be reused once its entries are safely in an SST
func (w *WAL) Reset() error {
	var errs []error

	for i := range w.files {
		wf := &w.files[i]
		if wf.f == nil {
			errs = append(errs, fmt.Errorf("resetting wal file %d: %w", i, ErrClosed))
			continue
		}

		if err := wf.f.Truncate(0); err != nil {
			errs = append(errs, fmt.Errorf("truncating wal file %d: %w", i, err))
			continue
		}
		if err := preallocate(wf.f, w.cfg.FileSizeHint); err != nil {
			errs = append(errs, fmt.Errorf("pre-allocating wal file %d: %w", i, err))
			continue
		}

		wf.bytesWritten = 0
	}

	return errors.Join(errs...)
}

// Close closes every log file. The WAL is unusable afterwards
func (w *WAL) Close() error {
	var errs []error

	for i := range w.files {
		wf := &w.files[i]
		if wf.f == nil {
			continue
		}
		if err := wf.f.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing wal file %d: %w", i, err))
		}
		wf.f = nil
	}

	return errors.Join(errs...)
}

// encodeSeqNr shifts the sequence number by one so that a zero, which is what a
// pre-allocated but never written region reads back as, marks an unwritten
// entry to the replayer
func encodeSeqNr(seqNr uint64) uint64 {
	return seqNr + 1
}

func decodeSeqNr(encoded uint64) uint64 {
	return encoded - 1
}
