package record

import (
	"errors"
	"math"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/keys"
)

type Kind byte

const (
	KindValue     Kind = 1
	KindTombstone Kind = 2
	MaxPayloadLen      = math.MaxUint16
)

var (
	ErrInvalidKind    = errors.New("invalid entry kind")
	ErrTooLarge       = errors.New("record does not fit inline")
	ErrTombstoneValue = errors.New("tombstone has a value")
)

func (k Kind) Valid() bool { return k == KindValue || k == KindTombstone }

func (k Kind) String() string {
	switch k {
	case KindValue:
		return "value"
	case KindTombstone:
		return "tombstone"
	default:
		return "invalid"
	}
}

type Entry struct {
	Key, Value []byte
	Kind       Kind
}

func (e Entry) Validate() error {
	return e.ValidateForBlock(block.DefaultBlockCfg())
}

// ValidateForBlock checks the tagged WAL payload and the inline SST entry,
// which also carries an eight-byte sequence number.
func (e Entry) ValidateForBlock(cfg block.BlockCfg) error {
	if len(e.Key) < keys.MinKeyLen || len(e.Key) > keys.MaxKeyLen {
		return keys.ErrInvalidKeyLen
	}
	if !e.Kind.Valid() {
		return ErrInvalidKind
	}
	if e.Kind == KindTombstone && len(e.Value) != 0 {
		return ErrTombstoneValue
	}
	if len(e.Value) >= MaxPayloadLen || !cfg.Fits(len(e.Key), 8+1+len(e.Value)) {
		return ErrTooLarge
	}
	return nil
}

func (e Entry) AppendPayload(dst []byte) []byte {
	return append(append(dst, byte(e.Kind)), e.Value...)
}

func Decode(key, payload []byte) (Entry, error) {
	return DecodeForBlock(key, payload, block.DefaultBlockCfg())
}

// DecodeForBlock decodes a WAL payload and checks its fit in the target block.
func DecodeForBlock(key, payload []byte, cfg block.BlockCfg) (Entry, error) {
	if len(payload) == 0 {
		return Entry{}, ErrInvalidKind
	}
	e := Entry{Key: key, Kind: Kind(payload[0]), Value: payload[1:]}
	return e, e.ValidateForBlock(cfg)
}
