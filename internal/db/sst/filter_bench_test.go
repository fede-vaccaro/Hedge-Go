package sst

import (
	"encoding/binary"
	"testing"

	"hedgedb/go/internal/db/qf"
	"hedgedb/go/internal/db/record"
)

func BenchmarkFilterMisses(b *testing.B) {
	const keys = 12288
	var paths [4]string
	for i := range paths {
		entries := make([]record.Entry, keys)
		for j := range entries {
			key := binary.BigEndian.AppendUint32(nil, uint32(8*j+2*i))
			entries[j] = record.Entry{Key: key, Kind: record.KindValue}
		}
		table := buildFilterTable(b, Config{UseQuotientFilter: true, MaxKeys: keys}, entries, 1)
		paths[i] = table.Path()
	}
	var misses [16384][4]byte
	for i := range misses {
		binary.BigEndian.PutUint32(misses[i][:], uint32(9+4*i))
	}

	for _, mode := range []string{"off", "mixed", "on"} {
		b.Run(mode, func(b *testing.B) {
			var tables [len(paths)]*SST
			var files [len(paths)]countedFile
			var memory MemoryUsage
			var candidates int
			var r Reader
			for i, path := range paths {
				enabled := mode == "on" || mode == "mixed" && i%2 == 0
				table := openFilterTable(b, path, Config{UseQuotientFilter: enabled, Memory: &memory})
				tables[i] = table
				if _, _, found, err := table.Lookup(&r, table.footer.smallest); err != nil || !found {
					b.Fatalf("warm lookup: found %v, err %v", found, err)
				}
				files[i].tableFile = table.file
				table.file = &files[i]
				for j := range misses {
					if !table.filter.Enabled() || table.filter.MayContain(qf.Hash(misses[j][:])) {
						candidates++
					}
				}
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				q := NewQuery(misses[i][:])
				for _, table := range tables {
					if _, _, found, err := table.LookupQuery(&r, &q); err != nil || found {
						b.Fatalf("miss: found %v, err %v", found, err)
					}
				}
				i = (i + 1) % len(misses)
			}
			var reads, positives int
			for i, table := range tables {
				reads += files[i].reads
				if table.filter.Enabled() {
					positives += files[i].reads
				}
			}
			b.ReportMetric(float64(candidates)/float64(len(misses)), "candidates/key")
			b.ReportMetric(float64(reads)/float64(b.N), "reads/op")
			b.ReportMetric(float64(positives)/float64(b.N), "false-positives/op")
			b.ReportMetric(float64(memory.IndexBytes()), "index-B")
			b.ReportMetric(float64(memory.FilterBytes()), "filter-B")
		})
	}
}
