package qf

import (
	"encoding/binary"

	"github.com/cespare/xxhash"
)

// Builder is single-writer. The caller owns the buffer and must keep it
// private until Finish succeeds.
type Builder struct {
	buf    []byte
	filter Filter
	count  uint64
	err    error
}

// NewBuilder initializes a buffer of the size reported by Size.
// An empty buffer disables filtering.
func NewBuilder(buf []byte) (*Builder, error) {
	if len(buf) == 0 {
		return &Builder{}, nil
	}
	f, err := layout(buf)
	if err != nil {
		return nil, err
	}
	clear(buf)
	copy(buf, magic)
	return &Builder{buf: buf, filter: f}, nil
}

// Add inserts a user-key hash. Identical fingerprints share one slot.
// An insertion error prevents Finish from returning a partial filter.
func (b *Builder) Add(hash uint64) error {
	if b.err != nil {
		return b.err
	}
	f := b.filter
	if !f.Enabled() {
		return nil
	}
	if b.count >= (f.mask+1)/4*3 {
		if f.MayContain(hash) {
			return nil
		}
		b.err = ErrFull
		return b.err
	}
	q := hash >> remainderBits & f.mask
	entry := uint32(hash&remainderMask) << 3
	home := f.slot(q)
	if home == 0 {
		b.set(q, entry|occupied)
		b.count++
		return nil
	}
	if home&occupied == 0 {
		b.set(q, home|occupied)
	}
	start := f.run(q)
	i := start
	if home&occupied != 0 {
		for {
			s := f.slot(i)
			if s>>3 == entry>>3 {
				return nil
			}
			if s>>3 > entry>>3 {
				break
			}
			i = (i + 1) & f.mask
			if f.slot(i)&continuation == 0 {
				break
			}
		}
		if i == start {
			b.set(i, f.slot(i)|continuation)
		} else {
			entry |= continuation
		}
	}
	if i != q {
		entry |= shifted
	}
	for {
		old := f.slot(i)
		b.set(i, entry|(old&occupied))
		if old == 0 {
			break
		}
		entry = old&^occupied | shifted
		i = (i + 1) & f.mask
	}
	b.count++
	return nil
}

func (b *Builder) set(i uint64, entry uint32) {
	bit := i * slotBits
	p := b.filter.table[bit/8:]
	shift := bit % 8
	word := binary.LittleEndian.Uint32(p)
	binary.LittleEndian.PutUint32(p, word&^(slotMask<<shift)|entry<<shift)
}

// Finish seals the caller's buffer for storage and returns a read-only
// view of the same bytes. It invalidates the builder.
func (b *Builder) Finish() (Filter, error) {
	if b.err != nil {
		return Filter{}, b.err
	}
	if b.filter.Enabled() {
		end := len(b.buf) - checksumSize
		binary.BigEndian.PutUint32(b.buf[end:], uint32(xxhash.Sum64(b.buf[:end])))
	}
	f := b.filter
	*b = Builder{err: ErrFinished}
	return f, nil
}
