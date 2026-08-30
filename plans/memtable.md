# Memtable

[Rewrite plan](README.md) · [Next → SST](sst.md)

**Goal** — Recover a write buffer from disk and hand a stable, sorted stream
to a future SST writer. Use a test consumer until the SST component exists.
Keep the existing `memtable.Memtable` as one buffer. Its owner coordinates
sequence numbers, WAL slots and rotation across buffers.

Start in `internal/db/memtable` and `internal/db/wal`. The reference paths are
`src/db/memtable.cc` and `src/db/wal.cc` in HedgeDB.

## Design choice — sticky routing to dedicated writers

Run N writer goroutines, each consuming one bounded Go channel. Within each
memtable generation, worker `i` owns WAL file `i`, its batch buffer and arena
shard `i`. All workers insert into the same concurrent skiplist. Stable
ownership lets workers reuse buffers and batch WAL writes without a shared
work queue or a custom scheduler.

Workers process one request at a time by default. Set `BatchSize` above 1
to group requests already waiting in the same queue.

Each writer holds its own cache-line-padded mutex from admission through
insertion. Rotation locks all stripes in writer order before swapping the
active table. Reads pin the tables under a separate lock.

Producers borrow a preferred queue index from `sync.Pool`, following the
existing WAL locality hint. Try a nonblocking send there first. If the queue
is full, pick another queue at random, remember it as the new preference
and wait for space. With one worker, wait on its queue. Return the hint
after dispatch. This favors reuse while keeping overload handling simple.
The fallback can block while another queue has space. Go can discard hints
at GC or move goroutines between threads, so correctness never depends on
thread affinity or on a key always reaching the same worker.

## Records and recovery

| Step | Change | Completion check |
| --- | --- | --- |
| M01 ✓ | Add a sequence allocator that reserves a contiguous range per batch. Keep explicit sequences on the low-level `Put` for replay. | Concurrent ranges never overlap. Restart resumes above a supplied maximum and an overflowing range fails as a whole. |
| M02 ✓ | Define the record payload shared by the WAL and SSTs. Encode the kind byte followed by the inline value. | Round-trip an empty value and a deletion as distinct records. Reject unknown kinds. |
| M03 ✓ | Define a size check for the first inline format. Count the tag in the WAL and include the tag, sequence and restart overhead in an empty data block. | Test the largest fitting record and one byte over with 1-byte and 255-byte keys. |
| M04 ✓ | Implement a single-file WAL reader with `ReadAt`, sequence decoding and checksum validation. | Read a valid prefix, recognize zero padding, distinguish a torn final entry from corruption, and report the failing offset. |
| M05 ✓ | Add WAL replay across writer files and slots in sequence order. Restore original sequences directly into a fresh buffer. | Shuffle appends across files, including repeated keys and deletes. Recover the newest version without logging it again. |
| M06 ✓ | Add explicit WAL sync and optional sync at byte intervals per file. | Test threshold crossings, sync of all writers and propagation of sync failures. |
| M07 ✓ | Give each use of a WAL slot a persistent generation number shared by its writer files. | Reusing a retired slot after a restart cannot confuse old and new records. |

## Concurrent writes

| Step | Change | Completion check |
| --- | --- | --- |
| M08 ✓ | Start N workers with one bounded channel each and a completion result per request. Use a test consumer first. | Every accepted request completes exactly once. A synchronous caller can reuse its key and value as soon as the call returns. |
| M09 ✓ | Route submissions with a pooled queue hint and the single random fallback described above. Initialize fresh hints across the N queues. | Force a preferred queue full, then all queues full. Verify fallback, backpressure and recovery without duplicate sends. Cover one worker and discarded hints. |
| M10 ✓ | Let each worker block for its first request, then drain immediately available requests up to a batch limit. Reuse its batch buffer. | A lone write proceeds without a timer. Bursts preserve queue order and respect the batch limit. |
| M11 ✓ | Append a batch to the worker's explicit WAL file using one reusable encoding buffer. Preserve individual record checksums and sync thresholds. | A normal batch takes one write. Verify file selection, replay, short writes and sync errors. |
| M12 ✓ | Pass the worker's arena shard through skiplist insertion for both node and value allocation. Keep the low-level concurrent `Put` safe. | Test distinct shards with a non-power-of-two worker count and concurrent inserts into the same key. |
| M13 ✓ | Validate before enqueue. Once a worker admits a batch to a generation, reserve its sequences, append the WAL, insert into the skiplist and acknowledge each caller after the requested durability condition. | Oversized writes leave no log entry. Failed appends expose no live version. Reverse completion order across workers and verify same-key updates and deletes match replay. |
| M14 ✓ | Stop admission on close, unblock pending producers and drain accepted requests before releasing resources. | Close with idle workers, full queues and an in-flight batch. Every caller returns and all workers exit. |
| M15 ✓ | Benchmark sticky routing against random routing with the same workers and channels. | Vary producer count and WAL use. Report throughput, p99 latency, allocations, fallback rate and records per WAL write. |

## Rotation and flush

Queues live across rotations. A queued request belongs to a generation only
when its worker admits the batch. Pause admission between batches during the
swap so a delayed worker cannot reserve newer sequences for the old table.
The background flush can then proceed while workers process the next table.

| Step | Change | Completion check |
| --- | --- | --- |
| M16 ✓ | Prepare the next memtable and WAL slot ahead of rotation. Bind each worker to its corresponding resources in that generation. | Preparing a replacement leaves the active table writable. A failed preparation keeps its WAL intact. |
| M17 ✓ | At the `Size()` budget, stop new batch admissions, finish admitted batches, swap generations once and resume workers. | Pause one worker mid-batch with requests still queued. No batch straddles the swap, every successful write appears once and sealed contents stay stable. |
| M18 ✓ | Pin active and sealed buffers for reads. Search newest first and stop on a tombstone. | Hold a read across retirement. The C arena stays live until release and older values stay hidden. Run `go test -asan ./internal/db/memtable`. |
| M19 ✓ | Expose a flush cursor over a sealed buffer. Emit only the first version of each user key, including tombstones. | Compare the sorted output with a reference map. A failed consumer can retry with the buffer and WAL intact. |

Keep the WAL until the manager durably publishes **all** partitions of its
generation. The owner can test retirement using an explicit acknowledgement.
Never infer that a generation is safe to retire from one SST's maximum sequence.

## M15 routing benchmark

One Linux amd64 run on a Ryzen 9 9900X3D with four workers, eight queued
requests per worker and a batch limit of 32. The consumer reserves sequences
and optionally appends to the WAL without fsync. Every case used 128 bytes
and two allocations per request. Each pair shows **sticky / random**.

| Producers | WAL | Million records/s | p99 (µs) | Fallback (%) | Records/WAL write |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Off | 2.28 / 2.61 | 1.56 / 1.26 | 0 / 0 | – |
| 1 | On | 1.00 / 1.04 | 2.34 / 2.40 | 0 / 0 | 1.00 / 1.00 |
| 8 | Off | 6.15 / 5.60 | 4.81 / 16.25 | 0 / 0 | – |
| 8 | On | 1.86 / 1.76 | 15.59 / 41.16 | 0 / 0 | 1.06 / 1.16 |
| 64 | Off | 1.77 / 3.21 | 28.77 / 161.83 | 0.03 / 8.94 | – |
| 64 | On | 3.20 / 2.94 | 82.31 / 159.75 | 3.06 / 8.89 | 1.81 / 2.22 |

```sh
go test ./internal/db/memtable -run '^$' -bench '^BenchmarkRouting$' -benchmem -benchtime=500ms
```
