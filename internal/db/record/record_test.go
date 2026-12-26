package record

import (
	"bytes"
	"errors"
	"testing"

	"hedgedb/go/internal/db/block"
)

func TestPayload(t *testing.T) {
	for _, e := range []Entry{
		{[]byte("k"), nil, KindValue},
		{[]byte("k"), []byte("v"), KindValue},
		{[]byte("k"), nil, KindTombstone},
	} {
		if err := e.Validate(); err != nil {
			t.Fatal(err)
		}
		got, err := Decode(e.Key, e.AppendPayload(nil))
		if err != nil || got.Kind != e.Kind || !bytes.Equal(got.Value, e.Value) {
			t.Fatalf("%v: %v %v", e, got, err)
		}
	}
	for _, p := range [][]byte{nil, {0}, {3}} {
		if _, err := Decode([]byte("k"), p); !errors.Is(err, ErrInvalidKind) {
			t.Fatal(err)
		}
	}
	if err := (Entry{Key: []byte("k"), Kind: 42}).Validate(); !errors.Is(err, ErrInvalidKind) {
		t.Fatal(err)
	}
}

func TestInlineLimit(t *testing.T) {
	cfg := block.DefaultBlockCfg()
	for _, tc := range []struct{ keyLen, limit int }{{1, 4071}, {255, 3817}} {
		key := make([]byte, tc.keyLen)
		for _, size := range []int{tc.limit, tc.limit + 1} {
			e := Entry{key, make([]byte, size), KindValue}
			fits := block.NewEncoder(cfg).Push(key, e.AppendPayload(make([]byte, 8))) == nil
			if (e.Validate() == nil) != fits || fits != (size == tc.limit) {
				t.Fatalf("key %d value %d fits=%v", tc.keyLen, size, fits)
			}
		}
	}
}

func TestConfiguredInlineLimit(t *testing.T) {
	for _, tc := range []struct{ size, limit int }{
		{2048, 2023},
		{8192, 8167},
		{65536, 65510},
		{128 << 10, MaxPayloadLen - 1},
	} {
		cfg := block.BlockCfg{BlockSize: tc.size, RestartGroupSize: 4}
		for _, size := range []int{tc.limit, tc.limit + 1} {
			e := Entry{Key: []byte("k"), Value: make([]byte, size), Kind: KindValue}
			want := size == tc.limit
			payload := e.AppendPayload(nil)
			_, err := DecodeForBlock(e.Key, payload, cfg)
			fits := len(payload) <= MaxPayloadLen && block.NewEncoder(cfg).Push(e.Key, e.AppendPayload(make([]byte, 8))) == nil
			if (e.ValidateForBlock(cfg) == nil) != want || (err == nil) != want || fits != want {
				t.Fatalf("block %d value %d fits=%v decode=%v", tc.size, size, fits, err)
			}
		}
	}
}
