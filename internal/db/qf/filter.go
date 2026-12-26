// Package qf implements optional, immutable SST quotient filters.
// The packed runs are adapted from github.com/nomon/qf-go at 27af614b31df
// (MIT, see LICENSE). The filter borrows its storage from the SST.
package qf

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/cespare/xxhash"
)

const (
	magic         = "QF01"
	checksumSize  = 4
	remainderBits = 10
	remainderMask = 1<<remainderBits - 1
	slotBits      = remainderBits + 3
	slotMask      = 1<<slotBits - 1
	occupied      = 1
	continuation  = 2
	shifted       = 4
)

var (
	ErrSize     = errors.New("invalid quotient filter size")
	ErrCorrupt  = errors.New("invalid quotient filter encoding")
	ErrFull     = errors.New("quotient filter capacity exceeded")
	ErrFinished = errors.New("quotient filter builder already finished")
)

// Filter is safe for concurrent queries while its backing bytes remain
// immutable and live. The zero value allows every candidate through.
type Filter struct {
	table []byte
	mask  uint64
}

// Hash computes the QF01 fingerprint input once per user key across SSTs.
func Hash(key []byte) uint64 { return xxhash.Sum64(key) }

// Size returns the required buffer length for at most 75% occupancy.
// A zero count needs no filter section.
func Size(maxKeys uint64) (int, error) {
	if maxKeys == 0 {
		return 0, nil
	}
	slots := uint64(8)
	for maxKeys > slots/4*3 {
		if slots == 1<<(64-remainderBits) {
			return 0, ErrSize
		}
		slots *= 2
	}
	n := uint64(len(magic)+checksumSize) + slots/8*slotBits
	if n > math.MaxInt {
		return 0, ErrSize
	}
	return int(n), nil
}

// Open validates a complete QF01 section without copying it. An absent
// section is represented by an empty slice.
func Open(buf []byte) (Filter, error) {
	if len(buf) == 0 {
		return Filter{}, nil
	}
	f, err := layout(buf)
	if err != nil {
		return Filter{}, err
	}
	end := len(buf) - checksumSize
	if string(buf[:len(magic)]) != magic || binary.BigEndian.Uint32(buf[end:]) != uint32(xxhash.Sum64(buf[:end])) || !f.validRuns() {
		return Filter{}, ErrCorrupt
	}
	return f, nil
}

func (f Filter) validRuns() bool {
	var start uint64
	for start <= f.mask && f.slot(start) != 0 {
		start++
	}
	if start > f.mask {
		return false
	}
	var prev uint32
	pending := 0
	for n := uint64(1); n <= f.mask+1; n++ {
		s := f.slot((start + n) & f.mask)
		switch {
		case s == 0:
			if pending != 0 {
				return false
			}
		case s&continuation != 0:
			if prev == 0 || s&shifted == 0 || s>>3 <= prev>>3 {
				return false
			}
			pending += int(s & occupied)
		default:
			if (pending > 0) != (s&shifted != 0) {
				return false
			}
			pending += int(s&occupied) - 1
			if pending < 0 {
				return false
			}
		}
		prev = s
	}
	return true
}

func layout(buf []byte) (Filter, error) {
	n := len(buf) - len(magic) - checksumSize
	if n <= 0 || n%slotBits != 0 {
		return Filter{}, ErrSize
	}
	slots := uint64(n/slotBits) * 8
	if slots&(slots-1) != 0 || slots > 1<<(64-remainderBits) {
		return Filter{}, ErrSize
	}
	return Filter{table: buf[len(magic):], mask: slots - 1}, nil
}

// Enabled reports whether this SST has an active filter.
func (f Filter) Enabled() bool { return f.table != nil }

// MayContain accepts a precomputed Hash. Only a negative result rules out
// the SST. Callers must still check the actual key on a positive result.
func (f Filter) MayContain(hash uint64) bool {
	if !f.Enabled() {
		return true
	}
	q := hash >> remainderBits & f.mask
	if f.slot(q)&occupied == 0 {
		return false
	}
	r := uint32(hash & remainderMask)
	i := f.run(q)
	for {
		v := f.slot(i) >> 3
		if v >= r {
			return v == r
		}
		i = (i + 1) & f.mask
		if f.slot(i)&continuation == 0 {
			return false
		}
	}
}

func (f Filter) slot(i uint64) uint32 {
	bit := i * slotBits
	return binary.LittleEndian.Uint32(f.table[bit/8:]) >> (bit % 8) & slotMask
}

func (f Filter) run(q uint64) uint64 {
	bucket := q
	for f.slot(bucket)&shifted != 0 {
		bucket = (bucket - 1) & f.mask
	}
	i := bucket
	for bucket != q {
		i = (i + 1) & f.mask
		for f.slot(i)&continuation != 0 {
			i = (i + 1) & f.mask
		}
		bucket = (bucket + 1) & f.mask
		for f.slot(bucket)&occupied == 0 {
			bucket = (bucket + 1) & f.mask
		}
	}
	return i
}
