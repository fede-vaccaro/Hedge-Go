# Leveled compaction

[Rewrite plan](README.md)

Add this policy after size-tiered compaction. Reuse the merge and publication steps G08 and G09 from the [SST manager](sst_manager.md).

| Step | Change | Completion check |
| --- | --- | --- |
| L01 | Add a selectable leveled policy with per-level byte targets. Allow overlapping L0 files and enforce sorted, disjoint ranges at L1 and deeper. | Validate level invariants on open. Reject switching an overlapping layout directly into leveled mode. |
| L02 | Select source files and all required overlaps in the next level, including expansion for overlapping L0 inputs. | Test nested ranges, shared endpoints, disjoint ranges and chained overlaps. |
| L03 | Split merged outputs at user-key boundaries near a target file size and publish through G09. | Repeated compactions and reopen preserve disjoint ranges and match the size-tiered reference history. |
| L04 | Binary-search disjoint levels during point lookup. | Probe at most one SST per level below L0. Compare read, write and space amplification with size-tiered compaction on the same workload. |
