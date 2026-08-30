package wal

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"

	"hedgedb/go/internal/db/keys"

	"github.com/cespare/xxhash"
)

var ErrCorrupt = errors.New("corrupt wal entry")

type Entry struct {
	SeqNr        uint64
	Key, Payload []byte
}

type Reader struct {
	src    *bufio.Reader
	offset int64
}

func NewReader(src io.ReaderAt) *Reader {
	return &Reader{src: bufio.NewReader(io.NewSectionReader(src, 0, math.MaxInt64))}
}

func (r *Reader) Next() (Entry, error) {
	e, err := r.read()
	if err != nil {
		if err == io.EOF {
			return Entry{}, io.EOF
		}
		return Entry{}, fmt.Errorf("wal offset %d: %w", r.offset, err)
	}
	r.offset += int64(EntryLen(len(e.Key), len(e.Payload)))
	return e, nil
}

func (r *Reader) read() (Entry, error) {
	header, err := r.peek(SizeOfSeqNr)
	if err != nil {
		return Entry{}, err
	}
	seq := binary.BigEndian.Uint64(header)
	if seq == 0 {
		for {
			b, err := r.src.ReadByte()
			if err != nil {
				return Entry{}, err
			}
			if b != 0 {
				return Entry{}, ErrCorrupt
			}
		}
	}
	const start = SizeOfSeqNr + SizeOfKeyLen
	header, err = r.peek(start)
	if err != nil {
		return Entry{}, err
	}
	keyLen := keys.DecodeKeySize(header[SizeOfSeqNr])
	if keyLen < keys.MinKeyLen {
		return Entry{}, ErrCorrupt
	}
	end := start + keyLen
	header, err = r.peek(end + SizeOfValueLen)
	if err != nil {
		return Entry{}, err
	}
	n := int(binary.BigEndian.Uint16(header[end:]))
	buf := make([]byte, EntryLen(keyLen, n))
	if _, err := io.ReadFull(r.src, buf); err != nil {
		return Entry{}, err
	}
	checksum := len(buf) - SizeOfChecksum
	if binary.BigEndian.Uint32(buf[checksum:]) != uint32(xxhash.Sum64(buf[:checksum])) {
		return Entry{}, ErrCorrupt
	}
	return Entry{
		SeqNr:   decodeSeqNr(seq),
		Key:     buf[start:end:end],
		Payload: buf[end+SizeOfValueLen : checksum : checksum],
	}, nil
}

func (r *Reader) peek(n int) ([]byte, error) {
	b, err := r.src.Peek(n)
	if err == io.EOF && len(b) > 0 {
		return nil, io.ErrUnexpectedEOF
	}
	return b, err
}

func Replay(paths []string, apply func(Entry) error) error {
	var entries []Entry
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		r := NewReader(f)
		for {
			e, err := r.Next()
			if err != nil {
				f.Close()
				if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
					break
				}
				return fmt.Errorf("%s: %w", path, err)
			}
			entries = append(entries, e)
		}
	}
	slices.SortFunc(entries, func(a, b Entry) int { return cmp.Compare(a.SeqNr, b.SeqNr) })
	for _, e := range entries {
		if err := apply(e); err != nil {
			return err
		}
	}
	return nil
}
