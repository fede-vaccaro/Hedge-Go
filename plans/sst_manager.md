# SST manager

[Rewrite plan](README.md) · [Next → Reads across tables](reads.md)

**Goal** — Publish completed [F01 flush batches](flush.md) safely, recover
the database and bound the number of files. Start with size-tiered compaction.
Keep input selection separate from merging and publication so leveled
compaction can reuse both.
See `src/db/sst_manager.cc`, `src/db/sst_manager_loader.cc` and
`src/db/merge/` in HedgeDB.

## Pinning individual SSTs

Use the [S13 reference contract](sst.md#resource-ownership-and-lifetime).
The manager owns one reference to each installed SST. Reference counts
belong to individual SSTs. The partition's `RWMutex` protects membership
and the handoff of references. There is no partition view reference count.

**Readers.** Under the partition read lock, select candidates, call
`Acquire()` on each and save the pointers in a reader-owned list. Unlock
before probing filters, seeking indexes or doing file I/O. Release every
candidate on every exit, including unused candidates on an early hit and
those acquired before an error. Copy borrowed results before releasing
the last reference that protects them.

For overlapping SSTs, compute [the filter hash](sst.md#optional-quotient-filter)
once per point query when the first enabled filter is encountered. Keep
unfiltered SSTs and positive matches. Resolve the surviving candidates by
sequence, including tombstones. A filter hit alone cannot end the search.

Loading a pointer and then acquiring it after unlocking is unsafe. A
compaction could remove the SST and free its index between those operations.
An atomic pointer load alone has the same race.

**Publication.** The flush batch or compaction job owns each output until installation. Commit
the manifest before installing the replacement in memory. Under the affected
partition write locks, transfer the output references to the manager and
detach removed inputs. Keep the references for unchanged tables. Unlock
before releasing the manager's references to detached inputs so file closure
and deallocation happen outside the locks. For a flush, install the entire
batch before acknowledging the sealed generation.

**Compaction.** Apply the current filter setting to each output regardless
of input settings. When enabled, size from an upper bound such as the sum
of input record counts and build from emitted keys after merging versions
and deciding which tombstones to retain.

Pin the selected inputs under the partition lock before
dispatch. The job holds these references independently of the manager and
releases them on success, error or cancellation. Close any iterators it
opened. A failed publication leaves the installed inputs owned by the
manager. Release abandoned output handles and delete only files known to
be unpublished. If the manifest commit outcome is uncertain, preserve the
files and WAL for recovery.

**Retirement and shutdown.** Queue an obsolete file for deletion only
after durable removal from the manifest. Capture the file identity and
destruction signal before dropping the manager's reference. The cleanup
worker waits for that signal before unlinking the file. Holding an extra
SST reference while waiting would prevent the count from reaching zero. On
shutdown, stop new acquisitions, drain jobs and release manager references.
Keep files named by the manifest available for reopen.

For example, an installed SST starts at one reference. A reader and a
compaction job raise the count to three. After replacement the manager
releases its reference, leaving two. The job finishes and releases its
input, leaving one. The reader can still seek and read the old file. Its
final release destroys the handle and permits obsolete file removal.

## Partition state and recovery

| Step | Change | Completion check |
| --- | --- | --- |
| G01 | Reuse the F01 partition mapping for manager lookups and batch validation. | Verify lookups route to the partition written by F01. Reject duplicate partition IDs and SST key ranges outside their partition. |
| G02 | Protect partition membership and pin individual SSTs under the partition lock. | Pause a reader after acquisition, replace its SST and resume the read. Check early hits, errors and concurrent removal under the race detector. |
| G03 | Persist a versioned manifest of live files, levels, key ranges, the highest committed sequence and the last consecutively published WAL generation. | Reopen the same view. Detect a missing referenced SST and ignore unreferenced output files. |
| G04 | Publish F01 batches to L0 in generation order. Sync SST directory entries, atomically replace and sync the manifest, install the batch by ownership transfer, then call `Owner.Acknowledge`. | Inject failures around each boundary. Reopen to either the old or the complete new generation. An acknowledgement failure after installation must never discard installed outputs. |
| G05 | Recover the manifest, replay uncommitted WAL generations and restore the sequence allocator. | Crash before and after WAL retirement. Reopen twice with no lost updates, resurrected deletes or reused sequence numbers. |
| G06 | Resolve point reads across overlapping SSTs by highest matching sequence, including tombstones. Use file sequence bounds to skip older candidates. | A newly compacted file containing an old value cannot hide a newer write or deletion in another file. |
| G07 | Connect the public database lifecycle and point operations to the owner and manager. Return owned values across the API boundary. | Run put, overwrite, delete, flush, close and reopen against a reference map, including empty values and misses. Check that shutdown releases handles and preserves live files. |

## Size-tiered compaction

| Step | Change | Completion check |
| --- | --- | --- |
| G08 | Pin compaction inputs and merge sorted SST iterators into the existing SST writer. Resolve duplicate keys by highest sequence and retain tombstones initially. | Permute input file order and confirm identical output, including deletes. Check reference balance on success, cancellation and write failure. |
| G09 | Publish compaction outputs and retire inputs in one manifest change. | Crash before and after publication. Hold an old input open across replacement and verify deletion waits for both durable removal and final release. |
| G10 | Select size-tiered jobs per partition using similarly sized runs and bounded merge widths. | Deterministic fixtures select the expected inputs and exclude files already in a job. |
| G11 | Schedule F01 and compaction in the background with backpressure on pending generations and L0 growth. | Stall compaction, observe writers block, resume and drain without deadlocking close. |
| G12 | Drop tombstones only when no older version outside the merge or active snapshot can need them. | A partial merge never resurrects a key. A fully covered merge can reclaim its deletion. |
