// Package keys holds the key-size contract shared by the block encoder, the WAL
// and the SST layer: keys are 1..255 bytes, so their length fits one byte.
package keys

import "fmt"

const (
	MinKeyLen = 1
	MaxKeyLen = 255
)

var ErrInvalidKeyLen = fmt.Errorf("invalid key size: it should be between %d and %d", MinKeyLen, MaxKeyLen)

func EncodeKeySize(v int) byte {
	// The correctness of Encode/DecodeKeySize is strictly dependent on Min and Max Key len
	return uint8(v)
}

func DecodeKeySize(v byte) int {
	// The correctness of Encode/DecodeKeySize is strictly dependent on Min and Max Key len
	return int(v)
}
