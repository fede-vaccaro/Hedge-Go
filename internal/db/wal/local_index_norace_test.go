//go:build !race

package wal

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

func seedLocalIndex(idx int64) {
	drainLocalIndexPool()

	seeded := new(int64)
	*seeded = idx
	indexPool.Put(seeded)
}

func TestLocalIndexIsReusedOnTheSameThread(t *testing.T) {
	pinLocalIndexPool(t)
	drainLocalIndexPool()

	first := acquireLocalIndex()
	if *first < 0 {
		t.Fatalf("a fresh index is %d, want a counter value", *first)
	}
	releaseLocalIndex(first)

	for i := range 100 {
		again := acquireLocalIndex()
		if again != first {
			t.Fatalf("acquire %d handed out %d, want the released index %d", i, *again, *first)
		}
		releaseLocalIndex(again)
	}
}

func TestAppendFollowsLocalIndex(t *testing.T) {
	pinLocalIndexPool(t)

	dir := t.TempDir()
	const nFiles, slotIdx = 4, 3

	w := newTestWAL(t, Config{BasePath: dir, SlotIdx: slotIdx, NThreads: nFiles, FileSizeHint: 1 << 16})

	const nAppends = nFiles * 2

	for i := range nAppends {
		seedLocalIndex(int64(i))

		if err := w.Append(uint64(i), fmt.Appendf(nil, "key-%d", i), []byte("value")); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	for fileIdx := range nFiles {
		if got, err := w.BytesWritten(fileIdx); err != nil || got == 0 {
			t.Fatalf("BytesWritten(%d) is (%d, %v), want a non-zero count", fileIdx, got, err)
		}

		entries := decodeFile(t, filepath.Join(dir, FileName(fileIdx, slotIdx)))
		if len(entries) != nAppends/nFiles {
			t.Fatalf("file %d holds %d entries, want %d", fileIdx, len(entries), nAppends/nFiles)
		}

		for _, entry := range entries {
			if got := int(entry.seqNr) % nFiles; got != fileIdx {
				t.Fatalf("index %d wrote to file %d, want file %d", entry.seqNr, fileIdx, got)
			}
			if want := fmt.Appendf(nil, "key-%d", entry.seqNr); !bytes.Equal(entry.key, want) {
				t.Fatalf("file %d: key is %q, want %q", fileIdx, entry.key, want)
			}
		}
	}
}
