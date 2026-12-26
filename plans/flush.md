# Memtable flush

[Rewrite plan](README.md) · [Next → SST manager](sst_manager.md)

**F01** follows [S13](sst.md#resource-ownership-and-lifetime). Implement the entire
two-pass flush as one independently testable operation. Given a sealed
memtable, return its generation ID and a complete batch of synced, unpublished
SSTs, one per nonempty partition. Exercise it directly with a real sealed
table and a temporary directory before the manager exists.

Use HedgeDB's `src/db/index_ops.cc` and `src/db/merge/write_buffer.h` as
references for range discovery and buffered output.

## Two passes over one generation

Pin the sealed generation through the [M19 flush cursor](memtable.md#rotation-and-flush).
Sync its WAL when enabled. Keep the generation pinned until all writers have
exited. Both passes use the same newest-version-per-key traversal, including
tombstones and original sequence numbers.

**Pass one — discover ranges.** Walk the sorted cursor once. For `2^p`
partitions, use the high `p` bits of the first two key bytes in big-endian
order, padding a missing second byte with zero. Allow `0 <= p <= 16`,
where zero selects a single partition. For each nonempty partition,
record its start position, exclusive end, distinct key count and total key
and tagged record bytes, including sequences. Use these statistics to size
the [optional quotient filter](sst.md#optional-quotient-filter) per partition
when enabled and estimate the file size for preallocation.
Keep only range descriptors, without copying or sorting the records.

**Pass two — write the ranges.** As soon as a boundary is known, hand the
completed range to a bounded set of workers. This lets discovery overlap
writing. Give each worker an independent cursor on the same pinned
generation, starting at its range boundary. Add this cursor support within
F01 so workers never share a mutable iterator or rescan earlier partitions.

Each worker streams its range into the [SST writer](sst.md). Build the
shortened index and optional filter as records pass through. Batch whole
data blocks in one reusable buffer per worker, starting with HedgeDB's
configurable 2 MiB default. Use ordinary blocking writes and drain the final
partial batch. Trim any excess preallocation, sync the file and retain the
completed index and filter for the returned handle without rereading the SST.

## Completion and ownership

Each worker transfers its SST's initial reference to the batch. Return the
batch only after every worker succeeds. The caller now owns one reference
per output. Installing the batch transfers those references to the manager
without changing the counts. A caller that abandons an unpublished batch
must release every handle and remove its unpublished files.

On worker failure, stop dispatch, join all workers and release every output
exactly once, including outputs already handed to the batch. Remove only
this attempt's unpublished files. On both success and failure, leave the
sealed table and WAL intact until the manager durably publishes the whole
generation.

The [SST manager](sst_manager.md) will later connect the batch to L0 and the
manifest, acknowledge the generation, and schedule background work. F01
can run without a manager, scheduler or public database API.

| Step | Change | Completion check |
| --- | --- | --- |
| F01 | Flush one sealed generation to a complete partitioned SST batch in two passes. | Run the standalone checks below and the race detector. |

- Compare the returned handles and reopened files with the sealed cursor.
  Cover overwrites, tombstones, empty values, short keys, partition boundaries,
  empty input, sparse partitions and the single-partition case.
- Count visits to verify each emitted key is processed once per pass. Force
  multiple write batches and a partial tail. Check the worker bound and
  verify the writer returns handles without reading the files back.
- Inject WAL sync, partition write and file sync failures, including a failure
  after another partition finishes. Verify no partial batch escapes, all
  workers exit, resident bytes and open descriptors return to baseline and
  retrying the same generation produces the expected files.
- Verify one owned reference per successful output. Test both transfer to a
  test consumer and abandonment of the entire unpublished batch.
