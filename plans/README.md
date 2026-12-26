# Hedge-Go rewrite plan

| Order | Component | Steps |
| --- | --- | --- |
| 1 | [Memtable](memtable.md) | M01–M19 |
| 2 | [SST](sst.md) | S01–S13 |
| 3 | [Memtable flush](flush.md) | F01 |
| 4 | [SST manager](sst_manager.md) | G01–G12 |
| 5 | [Reads across tables](reads.md) | R01–R03 |
| 6 | [Leveled compaction](leveled_compaction.md) | L01–L04 |

Each numbered step is
one independently reviewable change, including the test or benchmark in its
last column. Mark a step complete when that check and `go test ./...` pass.
Run `go test -race ./...` for concurrency changes.

The starting point is Go revision `e9cc63c`. The block codec, concurrent
skiplist, arena-backed memtable and WAL append path exist. The C++ reference
is HedgeDB `79c0629` on `sync-db`. Preserve its behavior where applicable.
The Go format only needs to round-trip with the Go implementation.
