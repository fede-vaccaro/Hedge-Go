package block

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/cespare/xxhash"
)

const testSeed = 4242

func newRNG() *rand.Rand {
	return rand.New(rand.NewPCG(testSeed, testSeed))
}

var valueCharSet = []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

func generateRandValue(rng *rand.Rand, size int) []byte {
	v := make([]byte, size)
	for i := range v {
		v[i] = valueCharSet[rng.IntN(len(valueCharSet))]
	}
	return v
}

func checkRestartKey(t *testing.T, buf []byte, pos int, key, value []byte) int {
	t.Helper()

	if got := DecodeKeySize(buf[pos]); got != len(key) {
		t.Fatalf("restart key at %d: encoded key length is %d, want %d", pos, got, len(key))
	}
	pos += SizeOfByte

	if got := buf[pos : pos+len(key)]; !bytes.Equal(got, key) {
		t.Fatalf("restart key at %d: got %q, want %q", pos, got, key)
	}
	pos += len(key)

	return checkValue(t, buf, pos, value)
}

func checkDeltaKey(t *testing.T, buf []byte, pos, sharedPrefixLen int, key, value []byte) int {
	t.Helper()

	if got := DecodeKeySize(buf[pos]); got != sharedPrefixLen {
		t.Fatalf("delta key at %d: encoded shared prefix length is %d, want %d", pos, got, sharedPrefixLen)
	}
	pos += SizeOfByte

	deltaLen := len(key) - sharedPrefixLen
	if got := DecodeKeySize(buf[pos]); got != deltaLen {
		t.Fatalf("delta key at %d: encoded delta length is %d, want %d", pos, got, deltaLen)
	}
	pos += SizeOfByte

	if got, want := buf[pos:pos+deltaLen], key[sharedPrefixLen:]; !bytes.Equal(got, want) {
		t.Fatalf("delta key at %d: got %q, want %q", pos, got, want)
	}
	pos += deltaLen

	return checkValue(t, buf, pos, value)
}

func checkValue(t *testing.T, buf []byte, pos int, value []byte) int {
	t.Helper()

	valueLen, n := binary.Uvarint(buf[pos:])
	if n <= 0 {
		t.Fatalf("value at %d: cannot decode the varint length (n=%d)", pos, n)
	}
	if int(valueLen) != len(value) {
		t.Fatalf("value at %d: encoded length is %d, want %d", pos, valueLen, len(value))
	}
	pos += n

	if got := buf[pos : pos+len(value)]; !bytes.Equal(got, value) {
		t.Fatalf("value at %d: got %d bytes that do not match the %d written", pos, len(got), len(value))
	}

	return pos + len(value)
}

func collectAll(t *testing.T, d *BlockDecoder) (keys, values [][]byte) {
	t.Helper()

	all, err := d.All()
	if err != nil {
		t.Fatalf("All: %v", err)
	}
	for k, v := range all {
		keys = append(keys, slices.Clone(k))
		values = append(values, slices.Clone(v))
	}
	if err := d.Err(); err != nil {
		t.Fatalf("iterating the block: %v", err)
	}
	return keys, values
}

func encodeBlock(t *testing.T, cfg BlockCfg, keys, values [][]byte) []byte {
	t.Helper()

	e := NewEncoder(cfg)
	for i := range keys {
		if err := e.Push(keys[i], values[i]); err != nil {
			t.Fatalf("Push(%d): %v", i, err)
		}
	}
	if err := e.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return e.Bytes()
}

func TestFindSharedPrefixLen(t *testing.T) {
	tests := []struct {
		name string
		a, b string
		want int
	}{
		{"both empty", "", "", 0},
		{"one empty", "", "abc", 0},
		{"no sharing", "abc", "xyz", 0},
		{"partial sharing", "afaf-afaf", "afaf-ffff", 5},
		{"identical", "abc", "abc", 3},
		{"prefix of the other", "ab", "abcd", 2},
		{"first byte only", "ba", "bz", 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := FindSharedPrefixLen([]byte(tc.a), []byte(tc.b)); got != tc.want {
				t.Errorf("FindSharedPrefixLen(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestVaruintLength(t *testing.T) {
	for _, v := range []uint64{0, 1, 63, 127, 128, 300, 16383, 16384, 1 << 20, 1 << 31} {
		want := len(binary.AppendUvarint(nil, v))
		if got := VaruintLength(v); got != want {
			t.Errorf("VaruintLength(%d) = %d, want %d", v, got, want)
		}
	}
}

func TestEncodeDecodeKeySizeRoundTrip(t *testing.T) {
	for size := MinKeyLen; size <= MaxKeyLen; size++ {
		if got := DecodeKeySize(EncodeKeySize(size)); got != size {
			t.Fatalf("DecodeKeySize(EncodeKeySize(%d)) = %d", size, got)
		}
	}
}

func TestPushRejectsInvalidKeyLen(t *testing.T) {
	e := NewEncoder(DefaultBlockCfg())

	if err := e.Push(nil, []byte("v")); !errors.Is(err, ErrInvalidKeyLen) {
		t.Errorf("Push with an empty key: got %v, want %v", err, ErrInvalidKeyLen)
	}
	if err := e.Push(bytes.Repeat([]byte("k"), MaxKeyLen+1), []byte("v")); !errors.Is(err, ErrInvalidKeyLen) {
		t.Errorf("Push with an oversized key: got %v, want %v", err, ErrInvalidKeyLen)
	}
	if e.KvCount() != 0 {
		t.Errorf("rejected pushes were counted: KvCount = %d, want 0", e.KvCount())
	}
}

func TestPushAfterCommitFails(t *testing.T) {
	e := NewEncoder(DefaultBlockCfg())
	if err := e.Push([]byte("key"), []byte("value")); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if err := e.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := e.Push([]byte("key2"), []byte("value")); !errors.Is(err, ErrCommitted) {
		t.Errorf("Push after Commit: got %v, want %v", err, ErrCommitted)
	}
	if err := e.Commit(); !errors.Is(err, ErrCommitted) {
		t.Errorf("second Commit: got %v, want %v", err, ErrCommitted)
	}
}

func TestCommitPadsToBlockSize(t *testing.T) {
	cfg := DefaultBlockCfg()
	keys := [][]byte{[]byte("aaaa"), []byte("aabb"), []byte("bbbb")}
	values := [][]byte{[]byte("0"), []byte("1"), []byte("2")}

	block := encodeBlock(t, cfg, keys, values)

	if len(block) != cfg.BlockSize {
		t.Fatalf("committed block is %d bytes, want %d", len(block), cfg.BlockSize)
	}

	d := NewBlockDecoder(cfg, block)
	kvCount, err := d.KvCount()
	if err != nil {
		t.Fatalf("KvCount: %v", err)
	}
	if kvCount != len(keys) {
		t.Errorf("footer KvCount = %d, want %d", kvCount, len(keys))
	}
	if len(d.offsets) != 1 || d.offsets[0] != 0 {
		t.Errorf("restart offsets = %v, want [0]", d.offsets)
	}
}

func TestResetReusesEncoder(t *testing.T) {
	cfg := DefaultBlockCfg()
	e := NewEncoder(cfg)

	if err := e.Push([]byte("first"), []byte("v0")); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if err := e.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	e.Reset()
	if e.KvCount() != 0 {
		t.Fatalf("KvCount after Reset = %d, want 0", e.KvCount())
	}

	key, value := []byte("second"), []byte("v1")
	if err := e.Push(key, value); err != nil {
		t.Fatalf("Push after Reset: %v", err)
	}
	if err := e.Commit(); err != nil {
		t.Fatalf("Commit after Reset: %v", err)
	}

	d := NewBlockDecoder(cfg, e.Bytes())
	got, err := d.Find(key)
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if !bytes.Equal(got, value) {
		t.Errorf("Find(%q) = %q, want %q", key, got, value)
	}
	if got, err := d.Find([]byte("first")); err != nil || got != nil {
		t.Errorf("Find(%q) = %q, %v; want nil, nil", "first", got, err)
	}
}

func TestPushOne(t *testing.T) {
	cfg := DefaultBlockCfg()
	e := NewEncoder(cfg)

	key := []byte("afaf-afaf-afaf-afaf")
	value := generateRandValue(newRNG(), 300)

	if err := e.Push(key, value); err != nil {
		t.Fatalf("Push: %v", err)
	}
	checkRestartKey(t, e.Bytes(), 0, key, value)

	it := NewBlockIterator(e.Bytes(), 0, e.KvCount(), cfg.RestartGroupSize)
	if err := it.Forward(); err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if !bytes.Equal(it.KeyRef(), key) {
		t.Errorf("key mismatch: got %q, want %q", it.KeyRef(), key)
	}
	if !bytes.Equal(it.ValueRef(), value) {
		t.Errorf("value mismatch: got %q, want %q", it.ValueRef(), value)
	}
	if !it.IsBlockFullyRead() {
		t.Error("IsBlockFullyRead = false after reading the only pair")
	}
	if err := it.Forward(); !errors.Is(err, io.EOF) {
		t.Errorf("Forward past the end: got %v, want io.EOF", err)
	}
}

func TestPushTwoDeltaKey(t *testing.T) {
	cfg := DefaultBlockCfg()
	rng := newRNG()

	key0 := []byte("afaf-afaf-afaf-afaf00000000000000000000000")
	key1 := []byte("afaf-ffff-ffff-ffff-ffff")
	value0 := generateRandValue(rng, 300)
	value1 := generateRandValue(rng, 32)

	block := encodeBlock(t, cfg, [][]byte{key0, key1}, [][]byte{value0, value1})

	pos := checkRestartKey(t, block, 0, key0, value0)
	checkDeltaKey(t, block, pos, 5, key1, value1)

	d := NewBlockDecoder(cfg, block)
	keys, values := collectAll(t, d)

	wantKeys := [][]byte{key0, key1}
	wantValues := [][]byte{value0, value1}
	if len(keys) != len(wantKeys) {
		t.Fatalf("read back %d pairs, want %d", len(keys), len(wantKeys))
	}
	for i := range wantKeys {
		if !bytes.Equal(keys[i], wantKeys[i]) {
			t.Errorf("key %d mismatch: got %q, want %q", i, keys[i], wantKeys[i])
		}
		if !bytes.Equal(values[i], wantValues[i]) {
			t.Errorf("value %d mismatch: got %q, want %q", i, values[i], wantValues[i])
		}
	}
}

func TestPushThreeTwoDeltaKeys(t *testing.T) {
	cfg := DefaultBlockCfg()
	rng := newRNG()

	key0 := []byte("afaf-afaf-afaf-afaf")
	key1 := []byte("afaf-ffff-ffff-ffff-ffff")
	key2 := []byte("afff-ffff-ffff-ffff-ffff")
	value0 := generateRandValue(rng, 300)
	value1 := generateRandValue(rng, 32)
	value2 := generateRandValue(rng, 128)

	wantKeys := [][]byte{key0, key1, key2}
	wantValues := [][]byte{value0, value1, value2}
	block := encodeBlock(t, cfg, wantKeys, wantValues)

	pos := checkRestartKey(t, block, 0, key0, value0)
	pos = checkDeltaKey(t, block, pos, 5, key1, value1)
	checkDeltaKey(t, block, pos, 2, key2, value2)

	d := NewBlockDecoder(cfg, block)
	keys, values := collectAll(t, d)

	if len(keys) != len(wantKeys) {
		t.Fatalf("read back %d pairs, want %d", len(keys), len(wantKeys))
	}
	for i := range wantKeys {
		if !bytes.Equal(keys[i], wantKeys[i]) {
			t.Errorf("key %d mismatch: got %q, want %q", i, keys[i], wantKeys[i])
		}
		if !bytes.Equal(values[i], wantValues[i]) {
			t.Errorf("value %d mismatch: got %q, want %q", i, values[i], wantValues[i])
		}
	}

	for i := range wantKeys {
		got, err := d.Find(wantKeys[i])
		if err != nil {
			t.Fatalf("Find(%q): %v", wantKeys[i], err)
		}
		if !bytes.Equal(got, wantValues[i]) {
			t.Errorf("Find(%q) = %q, want %q", wantKeys[i], got, wantValues[i])
		}
	}
}

func TestDecoderRejectsMalformedBuffer(t *testing.T) {
	cfg := DefaultBlockCfg()

	d := NewBlockDecoder(cfg, nil)
	if _, err := d.Find([]byte("k")); !errors.Is(err, ErrBufIsNil) {
		t.Errorf("Find on a nil buffer: got %v, want %v", err, ErrBufIsNil)
	}

	d = NewBlockDecoder(cfg, make([]byte, cfg.BlockSize/2))
	if _, err := d.Find([]byte("k")); !errors.Is(err, ErrShortBlock) {
		t.Errorf("Find on a half block: got %v, want %v", err, ErrShortBlock)
	}
}

func TestDecoderDetectsCorruption(t *testing.T) {
	cfg := DefaultBlockCfg()
	key, value := []byte("afaf-afaf"), []byte("some value")

	block := slices.Clone(encodeBlock(t, cfg, [][]byte{key}, [][]byte{value}))
	block[3] ^= 0xFF

	d := NewBlockDecoder(cfg, block)
	if _, err := d.Find(key); !errors.Is(err, ErrChecksumInvalid) {
		t.Errorf("Find on a corrupted block: got %v, want %v", err, ErrChecksumInvalid)
	}
}

func TestFindMissingKey(t *testing.T) {
	cfg := DefaultBlockCfg()
	keys := [][]byte{[]byte("bb"), []byte("dd"), []byte("ff")}
	values := [][]byte{[]byte("0"), []byte("1"), []byte("2")}

	d := NewBlockDecoder(cfg, encodeBlock(t, cfg, keys, values))

	for _, missing := range []string{"a", "aa", "cc", "ee", "zz", "bbb"} {
		got, err := d.Find([]byte(missing))
		if err != nil {
			t.Fatalf("Find(%q): %v", missing, err)
		}
		if got != nil {
			t.Errorf("Find(%q) = %q, want nil", missing, got)
		}
	}

	for i := range keys {
		got, err := d.Find(keys[i])
		if err != nil {
			t.Fatalf("Find(%q): %v", keys[i], err)
		}
		if !bytes.Equal(got, values[i]) {
			t.Errorf("Find(%q) = %q, want %q", keys[i], got, values[i])
		}
	}
}

func TestIteratorStopsAtRestartGroupEnd(t *testing.T) {
	cfg := BlockCfg{BlockSize: 4 * 1024, RestartGroupSize: 4}

	const numPairs = 10
	keys := make([][]byte, numPairs)
	values := make([][]byte, numPairs)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key-%02d", i))
		values[i] = []byte(fmt.Sprintf("value-%02d", i))
	}

	d := NewBlockDecoder(cfg, encodeBlock(t, cfg, keys, values))
	it, err := d.BlockIter()
	if err != nil {
		t.Fatalf("BlockIter: %v", err)
	}

	for i := range cfg.RestartGroupSize {
		if err := it.Forward(); err != nil {
			t.Fatalf("Forward(%d): %v", i, err)
		}
		if !bytes.Equal(it.KeyRef(), keys[i]) {
			t.Fatalf("key %d mismatch: got %q, want %q", i, it.KeyRef(), keys[i])
		}
		wantGroupEnd := i == cfg.RestartGroupSize-1
		if got := it.IsRestartGroupFullyRead(); got != wantGroupEnd {
			t.Errorf("after pair %d: IsRestartGroupFullyRead = %v, want %v", i, got, wantGroupEnd)
		}
		if it.IsBlockFullyRead() {
			t.Errorf("after pair %d: IsBlockFullyRead = true, want false", i)
		}
	}

	if err := it.Forward(); err != nil {
		t.Fatalf("Forward past the restart group: %v", err)
	}
	if !bytes.Equal(it.KeyRef(), keys[cfg.RestartGroupSize]) {
		t.Errorf("key %d mismatch: got %q, want %q", cfg.RestartGroupSize, it.KeyRef(), keys[cfg.RestartGroupSize])
	}

	for i := range keys {
		got, err := d.Find(keys[i])
		if err != nil {
			t.Fatalf("Find(%q): %v", keys[i], err)
		}
		if !bytes.Equal(got, values[i]) {
			t.Errorf("Find(%q) = %q, want %q", keys[i], got, values[i])
		}
	}
}

type numericRange struct{ lo, hi int }

func (r numericRange) sample(rng *rand.Rand) int {
	if r.hi <= r.lo {
		return r.lo
	}
	return r.lo + rng.IntN(r.hi-r.lo+1)
}

func (r numericRange) String() string { return fmt.Sprintf("%d_%d", r.lo, r.hi) }

type dataDistribution struct {
	keyLength    numericRange
	sharedPrefix numericRange
	valueLength  numericRange
}

func (d dataDistribution) invalid() bool {
	return d.keyLength.lo < d.sharedPrefix.hi
}

func (d dataDistribution) generateKeys(rng *rand.Rand, n int) [][]byte {
	const hexChars = "0123456789abcdef"

	keys := make([][]byte, n)
	for i := range keys {
		key := make([]byte, d.keyLength.sample(rng))
		for j := range key {
			key[j] = hexChars[rng.IntN(len(hexChars))]
		}
		keys[i] = key
	}
	slices.SortFunc(keys, bytes.Compare)

	for i := 1; i < len(keys); i++ {
		shared := d.sharedPrefix.sample(rng)
		for j := 1; j < shared; j++ {
			keys[i][j] = keys[i-1][j]
		}
	}

	slices.SortFunc(keys, bytes.Compare)
	return slices.CompactFunc(keys, bytes.Equal)
}

func TestRoundTripPushUntilBufferFull(t *testing.T) {
	keyLengths := []numericRange{{16, 32}, {8, 64}}
	sharedPrefixes := []numericRange{{1, 6}, {0, 16}}
	valueLengths := []numericRange{{16, 256}, {8, 1024}, {12, 16}}

	for _, keyLength := range keyLengths {
		for _, sharedPrefix := range sharedPrefixes {
			for _, valueLength := range valueLengths {
				dist := dataDistribution{keyLength, sharedPrefix, valueLength}
				name := fmt.Sprintf("KEY_%s__PREFIX_%s__VALUE_%s", keyLength, sharedPrefix, valueLength)

				t.Run(name, func(t *testing.T) {
					if dist.invalid() {
						t.Skip("the shared prefix can exceed the shortest key")
					}
					runRoundTrip(t, dist)
				})
			}
		}
	}
}

func runRoundTrip(t *testing.T, dist dataDistribution) {
	t.Helper()

	const numKeyPairs = 1024

	cfg := DefaultBlockCfg()
	rng := newRNG()

	keys := dist.generateKeys(rng, numKeyPairs)
	values := make([][]byte, len(keys))
	for i := range values {
		values[i] = generateRandValue(rng, dist.valueLength.sample(rng))
	}

	e := NewEncoder(cfg)
	inserted := 0
	for i := range keys {
		err := e.Push(keys[i], values[i])
		if errors.Is(err, ErrBufferFull) {
			break
		}
		if err != nil {
			t.Fatalf("Push(%d): %v", i, err)
		}
		inserted++
	}

	if inserted == 0 || inserted == len(keys) {
		t.Fatalf("expected the block to fill up, but it took %d of %d pairs", inserted, len(keys))
	}
	t.Logf("block capacity with these inputs: %d pairs", inserted)

	block := e.Bytes()
	if len(block) != cfg.BlockSize {
		t.Fatalf("block is %d bytes, want %d", len(block), cfg.BlockSize)
	}

	pos := 0
	for i := range inserted {
		if i%cfg.RestartGroupSize == 0 {
			pos = checkRestartKey(t, block, pos, keys[i], values[i])
			continue
		}
		pos = checkDeltaKey(t, block, pos, FindSharedPrefixLen(keys[i-1], keys[i]), keys[i], values[i])
	}

	d := NewBlockDecoder(cfg, block)
	gotKeys, gotValues := collectAll(t, d)

	if len(gotKeys) != inserted {
		t.Fatalf("iterated %d pairs, want %d", len(gotKeys), inserted)
	}
	for i := range gotKeys {
		if !bytes.Equal(gotKeys[i], keys[i]) {
			t.Fatalf("key %d mismatch: got %q, want %q", i, gotKeys[i], keys[i])
		}
		if !bytes.Equal(gotValues[i], values[i]) {
			t.Fatalf("value %d mismatch: got %d bytes, want %d", i, len(gotValues[i]), len(values[i]))
		}
	}
	if !slices.IsSortedFunc(gotKeys, bytes.Compare) {
		t.Error("keys are not sorted in the block")
	}

	for i := range keys {
		got, err := d.Find(keys[i])
		if err != nil {
			t.Fatalf("Find(%q): %v", keys[i], err)
		}
		if i < inserted {
			if !bytes.Equal(got, values[i]) {
				t.Fatalf("Find(key %d) returned %d bytes, want the %d written", i, len(got), len(values[i]))
			}
			continue
		}
		if got != nil {
			t.Fatalf("Find(key %d) found %d bytes for a key that was never pushed", i, len(got))
		}
	}
}

func TestBlockSizes(t *testing.T) {
	for _, size := range []int{512, 2048, 3000, 4096, 8192, 65536, 65537, 128 << 10} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cfg := DefaultBlockCfg()
			cfg.BlockSize = size
			e := NewEncoderWithBuf(cfg, make([]byte, size))
			var keys, values [][]byte
			for i := 0; ; i++ {
				key := binary.BigEndian.AppendUint32(nil, uint32(i))
				value := bytes.Repeat([]byte{byte(i)}, 127+i%3)
				err := e.Push(key, value)
				if err == ErrBufferFull {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				keys = append(keys, key)
				values = append(values, value)
			}
			if len(e.Bytes()) != size || len(keys) == 0 {
				t.Fatalf("got %d bytes, %d entries", len(e.Bytes()), len(keys))
			}
			d := NewBlockDecoder(cfg, e.Bytes())
			gotKeys, gotValues := collectAll(t, d)
			if !slices.EqualFunc(keys, gotKeys, bytes.Equal) || !slices.EqualFunc(values, gotValues, bytes.Equal) {
				t.Fatal("iteration differs from input")
			}
			for i, k := range keys {
				if v, err := d.Find(k); err != nil || !bytes.Equal(v, values[i]) {
					t.Fatalf("Find(%d): got %d bytes, %v", i, len(v), err)
				}
			}
		})
	}
}

func TestWideRestartOffset(t *testing.T) {
	cfg := BlockCfg{BlockSize: 128 << 10, RestartGroupSize: 1}
	keys := [][]byte{[]byte("a"), []byte("b")}
	values := [][]byte{make([]byte, 65536-5), []byte("last")}
	d := NewBlockDecoder(cfg, encodeBlock(t, cfg, keys, values))
	if got, err := d.Find(keys[1]); err != nil || !bytes.Equal(got, values[1]) {
		t.Fatalf("Find at offset 65536: %q, %v", got, err)
	}
	if d.offsets[1] != 65536 {
		t.Fatal(d.offsets)
	}
}

func TestWideCounts(t *testing.T) {
	cfg := BlockCfg{BlockSize: 1 << 20, RestartGroupSize: 1}
	e := NewEncoder(cfg)
	var key [4]byte
	const count = 1 << 16
	for i := range count {
		binary.BigEndian.PutUint32(key[:], uint32(i))
		if err := e.Push(key[:], key[:]); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Commit(); err != nil {
		t.Fatal(err)
	}
	d := NewBlockDecoder(cfg, e.Bytes())
	if n, err := d.KvCount(); err != nil || n != count || len(d.offsets) != count {
		t.Fatalf("entries %d, restarts %d, error %v", n, len(d.offsets), err)
	}
	if got, err := d.Find(key[:]); err != nil || !bytes.Equal(got, key[:]) {
		t.Fatalf("last key: %x, %v", got, err)
	}
}

func TestInvalidBlockConfig(t *testing.T) {
	for _, cfg := range []BlockCfg{{-1, 4}, {14, 4}, {4096, 0}, {4096, 3}} {
		if cfg.Validate() == nil || cfg.Fits(1, 0) {
			t.Fatalf("accepted invalid settings %+v", cfg)
		}
		if _, err := NewBlockDecoder(cfg, nil).KvCount(); !errors.Is(err, ErrInvalidBlockSize) && !errors.Is(err, ErrInvalidRestartGroupSize) {
			t.Fatalf("%+v: %v", cfg, err)
		}
	}
}

func TestInvalidWideTrailer(t *testing.T) {
	cfg := BlockCfg{BlockSize: 128 << 10, RestartGroupSize: 1}
	buf := encodeBlock(t, cfg, [][]byte{[]byte("a"), []byte("b")}, [][]byte{nil, nil})
	for _, field := range []int{1, 2, 3} {
		bad := slices.Clone(buf)
		pos := len(bad) - cfg.trailerLen(2) + field*cfg.indexWidth()
		binary.BigEndian.PutUint32(bad[pos:], ^uint32(0))
		end := len(bad) - SizeOfChecksum
		binary.BigEndian.PutUint32(bad[end:], uint32(xxhash.Sum64(bad[:end])))
		if _, err := NewBlockDecoder(cfg, bad).Find([]byte("b")); !errors.Is(err, ErrInvalidTrailer) {
			t.Fatalf("field %d: %v", field, err)
		}
	}
}
