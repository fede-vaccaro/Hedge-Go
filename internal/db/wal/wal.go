// Package wal implements the write-ahead log: pre-allocated append-only files
// holding checksummed key-value entries until they are folded into an SST.
//
// Only the write path exists so far: replay and fsync are still missing.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"unsafe"

	"hedgedb/go/internal/db/keys"

	"github.com/cespare/xxhash"
)

// FilePrefix starts every log file name: "<FilePrefix>.<threadIdx>.<slotIdx>"
const FilePrefix = "log"

// MaxValueLen is dictated by the 2-byte value length field of an entry
const MaxValueLen = math.MaxUint16

const (
	SizeOfSeqNr    = int(unsafe.Sizeof(uint64(0)))
	SizeOfKeyLen   = int(unsafe.Sizeof(byte(0)))
	SizeOfValueLen = int(unsafe.Sizeof(uint16(0)))
	SizeOfChecksum = int(unsafe.Sizeof(uint32(0)))

	EntryOverhead = SizeOfSeqNr + SizeOfKeyLen + SizeOfValueLen + SizeOfChecksum
)

// defaultEntryBufCap fits a typical entry; a larger one grows the buffer once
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

// lock guards the whole state: the local index steers writers towards distinct
// files, it does not guarantee it
type walFileState struct {
	f            *os.File
	buf          []byte // Assembly buffer, one whole entry, refilled per append
	bytesWritten uint64
	lock         sync.Mutex
}

type walFile struct {
	walFileState
	_ [walFilePadding]byte
}

// Two cache lines per writer: Go does not align slice elements, so only the
// padding keeps two live states off one line. A state that outgrows them fails
// to compile on a negative array length
const walFilePadding = 2*cacheLineSize - unsafe.Sizeof(walFileState{})

// WAL is a set of pre-allocated log files that Append spreads writers over
type WAL struct {
	cfg   Config
	files []walFile
}

func FileName(threadIdx, slotIdx int) string {
	return fmt.Sprintf("%s.%d.%d", FilePrefix, threadIdx, slotIdx)
}

func (w *WAL) fileFor(localIdx int64) int {
	return int(localIdx % int64(len(w.files)))
}

// EntryLen is the on-disk size of an entry holding a key and value that long
func EntryLen(keyLen, valueLen int) int {
	return EntryOverhead + keyLen + valueLen
}

// New opens, creating them if needed, the NThreads log files of one slot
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

		w.files[i].init(f)
	}

	return w, nil
}

// init arms a writer in place: the state holds a lock and must not be copied
func (wf *walFile) init(f *os.File) {
	wf.f = f
	wf.buf = make([]byte, 0, defaultEntryBufCap)
}

func (w *WAL) closeOpened(n int) {
	for i := range n {
		if w.files[i].f != nil {
			w.files[i].f.Close()
		}
	}
}

// Append writes one entry to the log file the caller's local index picks, so a
// goroutine that stays on one OS thread keeps appending to the same file. It is
// safe for concurrent use: the index is a hint, the file is locked for the write
func (w *WAL) Append(seqNr uint64, key, value []byte) error {
	localIdx := acquireLocalIndex()
	defer releaseLocalIndex(localIdx)

	fileIdx := w.fileFor(*localIdx)

	if len(key) < keys.MinKeyLen || len(key) > keys.MaxKeyLen {
		return keys.ErrInvalidKeyLen
	}
	if len(value) > MaxValueLen {
		return fmt.Errorf("%w: got %d", ErrValueTooLarge, len(value))
	}
	if seqNr == math.MaxUint64 {
		return ErrSeqNrOverflow
	}

	wf := &w.files[fileIdx]

	wf.lock.Lock()
	defer wf.lock.Unlock()

	if wf.f == nil {
		return ErrClosed
	}

	entry := wf.encodeEntry(seqNr, key, value)

	// One Write on an O_APPEND descriptor is one atomic append, which is what
	// keeps a concurrently written log file parseable
	n, err := wf.f.Write(entry)
	if err != nil {
		return fmt.Errorf("writing entry to wal file %d: %w", fileIdx, err)
	}
	if want := EntryLen(len(key), len(value)); n != want {
		return fmt.Errorf("partial write to wal file %d: %d != %d", fileIdx, n, want)
	}

	wf.bytesWritten += uint64(n)
	return nil
}

// encodeEntry serializes one entry into the writer's buffer:
//
//	[ seq_nr + 1 (8B) | key len (1B) ] [ key ]
//	[ value len  (2B) ] [ value ] [ checksum (4B) ]
//
// all integers big-endian, the checksum the low 32 bits of the xxhash of
// everything before it. The result aliases the buffer until the next call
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

	buf = binary.BigEndian.AppendUint32(buf, uint32(xxhash.Sum64(buf)))

	wf.buf = buf
	return buf
}

// BytesWritten is what thread threadIdx has appended since New or the last
// Reset; the fsync interval will key off it
func (w *WAL) BytesWritten(threadIdx int) (uint64, error) {
	if threadIdx < 0 || threadIdx >= len(w.files) {
		return 0, fmt.Errorf("%w: got %d, have %d files", ErrInvalidThreadIdx, threadIdx, len(w.files))
	}
	wf := &w.files[threadIdx]
	wf.lock.Lock()
	defer wf.lock.Unlock()
	return wf.bytesWritten, nil
}

// Reset empties every log file and re-arms its pre-allocation, so the WAL can
// be reused once its entries are safely in an SST
func (w *WAL) Reset() error {
	var errs []error

	for i := range w.files {
		wf := &w.files[i]

		wf.lock.Lock()
		if wf.f == nil {
			wf.lock.Unlock()
			errs = append(errs, fmt.Errorf("resetting wal file %d: %w", i, ErrClosed))
			continue
		}

		if err := wf.f.Truncate(0); err != nil {
			errs = append(errs, fmt.Errorf("truncating wal file %d: %w", i, err))
		} else if err := preallocate(wf.f, w.cfg.FileSizeHint); err != nil {
			errs = append(errs, fmt.Errorf("pre-allocating wal file %d: %w", i, err))
		} else {
			wf.bytesWritten = 0
		}
		wf.lock.Unlock()
	}

	return errors.Join(errs...)
}

// Close closes every log file. The WAL is unusable afterwards
func (w *WAL) Close() error {
	var errs []error

	for i := range w.files {
		wf := &w.files[i]

		wf.lock.Lock()
		if wf.f != nil {
			if err := wf.f.Close(); err != nil {
				errs = append(errs, fmt.Errorf("closing wal file %d: %w", i, err))
			}
			wf.f = nil
		}
		wf.lock.Unlock()
	}

	return errors.Join(errs...)
}

// encodeSeqNr shifts by one so that a zero, which is what a pre-allocated but
// never written region reads back as, marks an unwritten entry to the replayer
func encodeSeqNr(seqNr uint64) uint64 {
	return seqNr + 1
}

func decodeSeqNr(encoded uint64) uint64 {
	return encoded - 1
}
