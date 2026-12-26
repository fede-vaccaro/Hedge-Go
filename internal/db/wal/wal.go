// Package wal implements the write-ahead log: pre-allocated append-only files
// holding checksummed key-value entries until they are folded into an SST.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"unsafe"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/keys"
	"hedgedb/go/internal/db/record"

	"github.com/cespare/xxhash"
)

// FilePrefix starts every log file name: "<FilePrefix>.<threadIdx>.<slotIdx>".
const FilePrefix = "log"

// MaxValueLen is dictated by the 2-byte value length field of an entry.
const MaxValueLen = record.MaxPayloadLen

const (
	SizeOfSeqNr    = int(unsafe.Sizeof(uint64(0)))
	SizeOfKeyLen   = int(unsafe.Sizeof(byte(0)))
	SizeOfValueLen = int(unsafe.Sizeof(uint16(0)))
	SizeOfChecksum = int(unsafe.Sizeof(uint32(0)))

	EntryOverhead = SizeOfSeqNr + SizeOfKeyLen + SizeOfValueLen + SizeOfChecksum
)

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
	BasePath     string
	SlotIdx      int
	NThreads     int
	FileSizeHint int64
	SyncInterval uint64
	Generation   uint64
	// Block controls inline limits for AppendBatch. Zero fields use the block defaults.
	Block block.BlockCfg
}

const cacheLineSize = 64

type walFileState struct {
	f            *os.File
	buf          []byte
	bytesWritten uint64
	offset       int64
	failed       error
	lock         sync.Mutex
}

type walFile struct {
	walFileState
	_ [walFilePadding]byte
}

// Compile-time assertion: a writer's state fits the two cache lines it is
// padded to.
const walFilePadding = 2*cacheLineSize - unsafe.Sizeof(walFileState{})

// WAL is a set of pre-allocated log files that Append spreads writers over.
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

// EntryLen is the on-disk size of an entry holding a key and value that long.
func EntryLen(keyLen, valueLen int) int {
	return EntryOverhead + keyLen + valueLen
}

// New opens, creating them if needed, the NThreads log files of one slot.
func New(cfg Config) (*WAL, error) {
	if err := cfg.Block.WithDefaults().Validate(); err != nil {
		return nil, err
	}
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
		path := cfg.path(i)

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

		info, err := f.Stat()
		if err != nil {
			f.Close()
			w.closeOpened(i)
			return nil, err
		}
		dropPageCache(f)
		w.files[i].init(f)
		w.files[i].offset = info.Size()
	}

	if cfg.Generation != 0 {
		if err := syncDir(cfg.BasePath); err != nil {
			w.closeOpened(len(w.files))
			return nil, err
		}
	}
	return w, nil
}

func (cfg Config) path(i int) string {
	name := FileName(i, cfg.SlotIdx)
	if cfg.Generation != 0 {
		name += fmt.Sprintf(".%d", cfg.Generation)
	}
	return filepath.Join(cfg.BasePath, name)
}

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
// safe for concurrent use: the index is a hint, the file is locked for the
// write.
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

	wf.encodeEntry(seqNr, key, value)
	return wf.write(wf.f, w.cfg.SyncInterval, false)
}

func (w *WAL) AppendBatch(writer int, first uint64, entries []record.Entry, syncWrite bool) error {
	if writer < 0 || writer >= len(w.files) {
		return ErrInvalidThreadIdx
	}
	if uint64(len(entries)) > math.MaxUint64-first {
		return ErrSeqNrOverflow
	}
	wf := &w.files[writer]
	wf.lock.Lock()
	defer wf.lock.Unlock()
	if wf.f == nil {
		return ErrClosed
	}

	return wf.appendBatch(wf.f, first, entries, w.cfg, syncWrite)
}

func (wf *walFile) appendBatch(f logWriter, first uint64, entries []record.Entry, cfg Config, syncWrite bool) error {
	blockCfg := cfg.Block.WithDefaults()
	wf.buf = wf.buf[:0]
	for i, e := range entries {
		if err := e.ValidateForBlock(blockCfg); err != nil {
			return err
		}
		start := len(wf.buf)
		wf.buf = appendHeader(wf.buf, first+uint64(i), e.Key, len(e.Value)+1)
		wf.buf = e.AppendPayload(wf.buf)
		wf.buf = appendChecksum(wf.buf, start)
	}
	return wf.write(f, cfg.SyncInterval, syncWrite)
}

func appendHeader(buf []byte, seq uint64, key []byte, size int) []byte {
	buf = binary.BigEndian.AppendUint64(buf, encodeSeqNr(seq))
	buf = append(buf, keys.EncodeKeySize(len(key)))
	buf = append(buf, key...)
	return binary.BigEndian.AppendUint16(buf, uint16(size))
}

func appendChecksum(buf []byte, start int) []byte {
	return binary.BigEndian.AppendUint32(buf, uint32(xxhash.Sum64(buf[start:])))
}

func (wf *walFile) encodeEntry(seqNr uint64, key, value []byte) []byte {
	buf := appendHeader(wf.buf[:0], seqNr, key, len(value))
	wf.buf = appendChecksum(append(buf, value...), 0)
	return wf.buf
}

type logWriter interface {
	io.Writer
	Sync() error
	Truncate(int64) error
}

func (wf *walFile) write(f logWriter, interval uint64, syncWrite bool) error {
	if wf.failed != nil {
		return wf.failed
	}
	n, err := f.Write(wf.buf)
	if err == nil && n != len(wf.buf) {
		err = io.ErrShortWrite
	}
	after := wf.bytesWritten + uint64(n)
	if err == nil && (syncWrite || interval > 0 && wf.bytesWritten/interval != after/interval) {
		err = f.Sync()
	}
	if err != nil {
		if n > 0 {
			wf.failed = f.Truncate(wf.offset)
		}
		return errors.Join(err, wf.failed)
	}
	wf.offset += int64(n)
	wf.bytesWritten = after
	return nil
}

func (w *WAL) Sync() error {
	var errs []error
	for i := range w.files {
		wf := &w.files[i]
		wf.lock.Lock()
		if wf.f == nil {
			errs = append(errs, ErrClosed)
		} else if err := errors.Join(wf.failed, wf.f.Sync()); err != nil {
			errs = append(errs, fmt.Errorf("syncing wal file %d: %w", i, err))
		}
		wf.lock.Unlock()
	}
	return errors.Join(errs...)
}

// BytesWritten is what thread threadIdx has appended since New or the last
// Reset.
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
// be reused once its entries are safely in an SST.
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
		} else {
			wf.bytesWritten = 0
			wf.offset = 0
			wf.failed = nil
			if err := preallocate(wf.f, w.cfg.FileSizeHint); err != nil {
				errs = append(errs, fmt.Errorf("pre-allocating wal file %d: %w", i, err))
			}
		}
		wf.lock.Unlock()
	}

	return errors.Join(errs...)
}

// Close closes every log file. The WAL is unusable afterwards.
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

func encodeSeqNr(seqNr uint64) uint64 {
	return seqNr + 1
}

func decodeSeqNr(encoded uint64) uint64 {
	return encoded - 1
}
