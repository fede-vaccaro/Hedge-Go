# Reads across tables

[Rewrite plan](README.md) · [Next → Leveled compaction](leveled_compaction.md)

Use the [manager's per-SST pinning rules](sst_manager.md#pinning-individual-ssts).
A snapshot owns references to its selected SSTs until close. A scan or
batch that can outlive the snapshot must acquire its own references before
the snapshot releases them. Join outstanding reads before releasing their
references, including on error or cancellation.

| Step | Change | Completion check |
| --- | --- | --- |
| R01 | Capture a consistent read sequence and pin the corresponding memtables and individual SSTs together. | Pause an in-flight write during snapshot creation. Repeated reads of that snapshot stay identical after the writer finishes. Verify snapshot close releases every pin. |
| R02 | Merge visible versions over `[lower, upper)` for a snapshot range scan. | A scan spanning rotation and compaction matches its starting snapshot, with no duplicates or deleted keys. |
| R03 | Add batched point lookup. Reuse each key's hash across [filtered SSTs](sst.md#optional-quotient-filter) before grouping reads by file and block. Use bounded parallel `ReadAt` calls. | Match individual gets on the same snapshot with mixed filtered and unfiltered files, preserve input order and coalesce repeated block reads. |
