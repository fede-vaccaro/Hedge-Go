# SST

[Rewrite plan](README.md) · [Next → Memtable flush](flush.md)

**Goal** — Write, reopen and query one immutable table independently of the
manager. Use blocking `(*os.File).ReadAt` (`pread` on Linux) for file reads,
including scans, recovery and compaction. Use ordinary writes and sync.
There is no `io_uring` dependency or alternate ring path.

## C++ reference

Follow the split in HedgeDB's `src/db`. The block codec handles restart
search and decoding. The writer follows `index_ops.cc` and
`merge/write_buffer.h` for block rollover and section assembly. The SST
handle follows `sst.cc` for loading, filter probes, in-memory routing and
reads. Keep offset lookup separate from reading and searching a data block
so batched reads can group requests by offset.

| C++ | Go | One entry per |
| --- | --- | --- |
| Index page | Data block | User key |
| `_meta_index` | Encoded index blocks | Data block |
| `_super_index` | Resident meta-index | Index block |

## Second-level index

The C++ `src/db/index_ops.cc` writes one key per data block and
`src/db/sst.cc` expands those keys into memory on open.
In Go, each data block contributes one **inclusive upper bound**. Given the
block's last user key `last` and the next block's first user key `next`, choose
a separator `sep` in bytewise order such that **`last <= sep < next`**. The
final data block uses its actual last key. The footer always records the
actual SST key range.

### Shortening separators

When a data block fills, the unconsumed entry supplies `next`. Start at the
first byte after the common prefix of `last` and `next`. For each position
`i` from there, try only prefixes shorter than `last`. Skip `0xFF` bytes.
Copy `last[:i+1]`, increment byte `i` in the copy and use the first candidate
strictly below `next`. If a candidate equals `next`, retry further along the
original `last`. Keep `last` if no shorter candidate works, including when
`last` is a prefix of `next`.

For example, in hex, between `12 34 FF 78 90` and `12 35`, the first candidate
`12 35` equals the upper limit. Skip `FF` and use `12 34 FF 79`. For equal-length
keys such as 16-byte UUIDs, a single attempt at the first differing byte
suffices. If only the last byte differs, keep `last`.

### Encoding

Use `block.NewIndexEncoder(cfg)` and write each separator with `Push(sep, nil)`.
The trailer's `BlockType` selects the entry format. Data blocks (type 0)
encode a value length even for empty values. Index blocks (type 1) omit both
the length and the value on every restart and delta entry, saving one byte
per separator. Both formats share prefix compression, restart points, trailer
layout and checksum. The decoder rejects unknown types.

### Resident index

The **meta-index** is a sorted, in-memory array local to one SST. It has
one entry per **index block**. Each entry stores the block's last separator
(an inclusive upper bound) and its base ordinal (the zero-based number of
the first **data block** it covers). The entry's array position identifies
the fixed-size index block. Within that block there is one separator per
data block. Rebuild the meta-index from the encoded index on open.

Keep one immutable copy of the encoded index and a compact meta-index outside
the evictable data cache until the [final SST release](#resource-ownership-and-lifetime).
Favor a smaller resident footprint even if individual seeks cost slightly more CPU.

At construction or open, validate each index block once. Check its checksum,
type, counts, restart offsets and entry lengths. Reuse a temporary cursor to
build one meta-index entry per index block. Copy the last separator out of
the cursor's scratch buffer and record the number of data blocks covered by
preceding index blocks as the base ordinal.

The current `BlockDecoder` copies restart offsets into a `[]uint32` and owns a
mutable iterator. Avoid retaining either per index block. Decode restart
offset `i` directly from the encoded byte slice at `offsetsStart + i * width`.
Use `binary.BigEndian.Uint16` for blocks up to and including 64 KiB and
`binary.BigEndian.Uint32` for larger blocks. Each active reader reuses its
own cursor and key reconstruction buffer across blocks. A seek needs no
checksum pass or heap allocation once the cursor is initialized.

### Lookup

For example, consider this meta-index for an SST with three index blocks.

| Index block | Last separator | Base ordinal | Data blocks covered |
| --- | --- | --- | --- |
| 0 | `g` | 0 | 0–79 |
| 1 | `p` | 80 | 80–154 |
| 2 | `z` | 155 | 155 through the final block |

For target `m`, the first qualifying meta-index entry is `p`. Search index
block 1. If its first qualifying separator is at local ordinal 6, read
data block **80 + 6 = 86**. Both searches run entirely in memory.

1. Binary-search the meta-index for the first block whose last separator is
   at or above the target. If none qualifies, the SST has no candidate.
2. Binary-search the selected block's full restart keys using the encoded
   offsets. Start at the last restart at or below the target, or the first
   restart if the target precedes it.
3. Decode that group until the first separator at or above the target. If
   the group ends first, use the next restart if present. The local ordinal
   is `restartIndex * restartGroupSize + positionInGroup`.
4. Add the meta-index base to the local ordinal to get the data block number.
   A point lookup still requires an exact match in that data block.

For example, if one block ends at `fox` and the next starts at `owl`, the
separator is `g`. A point lookup for `g` checks the first block and misses.
A forward seek for `g` exhausts that block and continues at `owl`. A target
above the final separator needs no data read.

### Memory budget and verification

S05 measured one million binary UUIDv4 keys per SST, 32-byte values plus
the tag and sequence, 4 KiB blocks and restarts every four entries. The
shared index uses 65,948 bytes (16 encoded blocks, 16 × 16-byte meta-index
entries, 60 packed key bytes and a 96-byte Go header). That projects to
**62.9 MiB for one billion keys** across 1,000 such SSTs. A reader reuses
255 bytes of cursor scratch across SSTs. Keeping initialized decoders for
all the index blocks adds 22,336 bytes per SST per reader instead.

Each cell below gives **shared bytes / reader bytes / median ns per seek**.
All warm seeks allocated zero bytes. The two left columns share identical
encoded separators. Flat maxima use tightly packed fixed-width keys.
The 4 KiB minimum makes a flat array smaller for very small tables.

| Keys per SST | In place | Decoder per block | Encoded maxima | Flat maxima |
| --- | ---: | ---: | ---: | ---: |
| 1M UUIDv4 | 65,948 / 255 / 168 | 65,948 / 22,336 / 163 | 260,160 / 255 / 140 | 231,920 / 0 / 133 |
| 1M UUIDv7 | 82,505 / 255 / 139 | 82,505 / 23,300 / 151 | 189,984 / 255 / 166 | 216,256 / 0 / 136 |
| 1M random 24-byte | 74,186 / 255 / 176 | 74,186 / 25,206 / 178 | 426,104 / 255 / 163 | 393,488 / 0 / 160 |
| 1M shared prefix | 119,900 / 255 / 174 | 119,900 / 27,735 / 177 | 186,216 / 255 / 169 | 324,368 / 0 / 148 |
| 1K UUIDv4 | 4,224 / 255 / 41 | 4,224 / 639 / 46 | 4,224 / 255 / 37 | 272 / 0 / 13 |

Run `go test ./internal/db/sst -run '^$' -bench BenchmarkFindBlockID -benchmem -count=3 -benchtime=250ms`.
These samples used a Ryzen 9 9900X3D on Linux/amd64, Go 1.26.4 and
shuffled stored keys. UUIDv7 uses 1,000 keys per millisecond. Shared-prefix
keys have 16 common bytes and eight random bytes. Figures exclude allocator
rounding, filters, other SST metadata and data reads. Timings vary with load.

| Step | Change | Completion check |
| --- | --- | --- |
| S01 ✓ | Add a lower-bound seek to `block` returning the entry ordinal and an explicit found flag. Preserve exact `Find`. | Compare against a sorted slice for empty blocks, gaps, equality, restart boundaries and the final partial group. |
| S02 ✓ | Validate resident blocks once, read restart offsets in place and reuse a private cursor per reader. | Test both offset widths and reject malformed offsets and lengths. Parallel seeks on shared bytes pass the race detector. Warm seeks allocate nothing. |
| S03 ✓ | Emit one separator per data block using adjacent block boundaries. Finish with the actual final key. | Check the separator bounds, prefix cases, equality retries and runs of `0xFF`. Round-trip separators across multiple key-only index blocks. |
| S04 ✓ | Implement in-memory routing through the meta-index and encoded index. | Compare ordinals with a flat lower-bound search over separators across unevenly filled index blocks. Verify every stored key routes to its own block. |
| S05 ✓ | Compare in-place offsets with a decoder per block on identical encoded bytes. Also benchmark encoded full maxima and a flat array of maxima. | Report shared bytes and per-reader scratch separately, allocations per lookup and seek latency. Cover binary UUIDv4 and UUIDv7, random 24-byte keys, shared prefixes and small SSTs. |

## File format and I/O

The file contains **data blocks → second-level index blocks → optional
quotient filter → versioned footer** with no gaps. Both kinds of block use
the same fixed size (4 KiB by default). A data entry stores its user key
and a payload of eight big-endian sequence bytes, one kind byte and the value.
Keep the file identity separate from write recency.

The last 620 bytes hold the v1 footer. The first 104 bytes contain the
`HedgeSST` magic, version, block settings, section offsets, filter size,
block counts, packed meta-index key size, record count and sequence bounds.
Two 256-byte slots hold the actual smallest and largest keys, each prefixed
by its one-byte length. The final four bytes hold the low 32 bits of
xxHash64 over the preceding footer bytes. All integers are big-endian.
The meta-index uses 32-bit offsets, limiting packed meta-index keys to
4 GiB minus one byte per SST.

| Step | Change | Completion check |
| --- | --- | --- |
| S06 ✓ | Define the footer codec with magic, version, block settings, section bounds, counts, packed meta-index key byte count, key range, sequence bounds and checksum. | Round-trip metadata and reject unsupported versions, corrupt checksums and sections outside the file. |
| S07 ✓ | Pack a sorted unique stream into data blocks. Preserve the sequence with each tagged record for conflict resolution. | On `ErrBufferFull`, emit the committed block and retry the unconsumed entry once. Check exact fills, oversized entries and partial tails. |
| S08 ✓ | Assemble one SST from the data writer, second-level builder and footer. | Write a sorted test stream to a temporary file. Verify counts, separators, actual key range and offsets. An empty stream creates no SST. |
| S09 ✓ | Read the footer and load the entire encoded index. Validate it and rebuild the meta-index before sharing the SST with readers. | Newly built and reopened tables route identically. Reject truncated files, wrong block types, bad checksums and inconsistent counts. Verify no decoder or copied restart array is retained per block. |
| S10 ✓ | Implement point lookup using `dataStart + ordinal * blockSize` and exact `Find`. | Count `ReadAt` calls after open. Expect zero index reads and at most one data-block read per candidate SST. A short read or bad checksum is an error. |
| S11 ✓ | Add a forward SST iterator with seek and an exclusive upper bound. Advance to the next data block if the candidate has no key at or above the target. | Compare scans with the source stream across data and index block boundaries, including seeks in gaps and at synthetic separators. |
| S12 ✓ | Integrate the [optional quotient filter](#optional-quotient-filter) into SST build, open and point lookup. | Reopen with filtering on and off. Verify no false negatives for values or tombstones, no index seek or data read on a negative, and exact lookup on a false positive. |

## Optional quotient filter

Size-tiered compaction can leave many SSTs covering the same key range.
A filter tests whether a particular user key might occur in one file.
Only a negative answer eliminates that SST. A positive answer still needs
an exact lookup and the usual sequence and tombstone checks.

Use the Go implementation in [internal/db/qf](../internal/db/qf/filter.go),
adapted from [nomon/qf-go](https://pkg.go.dev/github.com/nomon/qf-go).
It takes precomputed hashes and borrows one packed buffer from its owner.
The SST layer supplies that buffer and controls its lifetime under S13.

| `UseQuotientFilter` | New SSTs | Existing SSTs |
| --- | --- | --- |
| `false` (default) | Omit the section. Record zero offset and length in the footer. | Skip loading and probing filters. Avoid filter allocations and hashing. |
| `true` | Build a filter from every emitted user key, including empty values and tombstones. | Load a filter when present. An unfiltered SST remains a candidate. |

Changing the setting on reopen requires no rewrite. Keep the section bounds
in the checksummed footer. Validate those bounds even when filtering is off.
When enabled, reject an invalid, truncated or corrupt section on open.
An absent section yields the zero-value `qf.Filter`, which always answers
“maybe”. Never use an incomplete filter to exclude a file.

**Build.** For a nonempty filtered build, set `Config.MaxKeys` to the distinct
output key count or a safe upper bound. Exceeding it fails the build.
`Open` ignores this field. Allocate the buffer size reported by
`qf.Size` and pass that buffer to `qf.NewBuilder`. Call `Add(qf.Hash(userKey))`
once per emitted record, excluding sequence and value bytes from the hash.
Abort the build on error. `Finish` seals the section and returns a read-only
view of the same bytes. Persist the exact section length excluding padding.

**Format.** `QF01` fixes the hash to seed-zero xxHash64. The low ten bits
hold the remainder and the next bits select the quotient. Each slot uses
13 bits including three metadata bits. Size to a power of two with at least
eight slots and at most 75% load. Pack slots least significant bit first,
with the occupied, continuation and shifted flags in bits 0–2. Prefix the
table with the four-byte magic and append the low 32 bits of xxHash64 over
the magic and table in big-endian order. `qf.Open` checks the
layout, checksum and run structure once before sharing the bytes.

**Reads.** After checking the actual SST range, probe the filter before
seeking the resident index. Create one `NewQuery(key)` and pass it to
`LookupQuery` across candidate SSTs. The query borrows the unchanged key
and computes its hash on the first enabled probe.
Apply this to point reads and individual keys in a batch. A negative for
the lower bound of a range says nothing about later keys in that range.

Test a mix of overlapping files with and without filters. A newer tombstone
must hide an older value even when only one file has a filter. Compare
results with filtering disabled. Measure candidate counts, data reads,
false positives and resident bytes separately from the index.

`BenchmarkFilterMisses` with `-benchtime=16384x` probes 16,384 absent
keys in the overlapping ranges of four SSTs with 12,288 keys each. Each
surviving candidate costs one data-block read. The four resident indexes
occupy 16,464 bytes in total, excluding the Go handles. All three modes
allocate zero bytes per warm lookup.

| Filters loaded | Candidates and reads | False positives | Filter bytes |
| --- | ---: | ---: | ---: |
| None | 65,536 | 0 | 0 |
| Two | 32,788 | 20 | 53,264 |
| All four | 43 | 43 | 106,528 |

## Resource ownership and lifetime

Each `*SST` owns its open file, resident index and optional quotient filter.
Embed a `refs atomic.Int64` in the Go handle. Pass the handle by pointer and
never copy it. The same rules apply to newly built and reopened tables.
The SST has no knowledge of partitions, levels or compactions.

### Resident storage

Use one contiguous C allocation per SST. Place the meta-index entries first
for alignment, then the encoded index blocks and packed meta-index keys.
Address blocks by ordinal and
store key offsets and lengths in the meta-index alongside the base ordinals.
Keep all Go pointers, including slice headers, in the Go handle. The optional
filter owns its own off-heap storage. Each SST can be freed independently
of the source memtable and other SSTs from the same flush.

Record the packed meta-index key byte count in the S06 footer so open can
size the allocation before decoding the blocks. Validate bounds and size
arithmetic before allocating. Load the encoded index directly into its
region and verify the byte count while rebuilding the meta-index. On build, retain
the finished bytes without a disk reread. Unwind partial allocations and
close the file on every construction error. Account for live index and
filter bytes separately across the database, including retired SSTs still
pinned by readers. Decrement those totals only when storage is freed.
Pass the same `*sst.MemoryUsage` in `Config.Memory` for all builds and opens
in a database. `IndexBytes()` and `FilterBytes()` report the two totals.
Omitting the pointer uses the process-wide `sst.DefaultMemory`.

### Reference contract

| Operation | Rule |
| --- | --- |
| Build or open | Return one owned reference with `refs = 1`. The caller must transfer it or release it. |
| Transfer | Hand an existing reference to the next owner. The count stays unchanged and the sender gives up its right to release that reference. |
| `Acquire()` | Atomically increment while holding a live reference or a lock that prevents its owner from releasing it. A Go pointer alone gives no lifetime guarantee. |
| `Release()` | Atomically drop one owned reference. Only the goroutine that decrements the count from one to zero calls private `destroy()`. Zero is terminal. |
| `destroy()` | Free the resident index and optional filter, close the descriptor exactly once and signal completion. Leave the file on disk. The manager decides when an obsolete file may be deleted. |

Treat acquisition after final release and count underflow as programming
errors. Fail fast on invalid transitions. A count check cannot replace
the caller's synchronization. Never access a handle or borrowed bytes after
giving up the reference that protects them. A synchronous lookup borrows
its caller's reference. Each iterator takes its own reference at creation.
Call `Close` even after a failed seek or early exit. For retirement, capture
`Path()` and `Done()` before releasing the manager's reference. Only the
final `Release()` can return a descriptor close error.

| Step | Change | Completion check |
| --- | --- | --- |
| S13 ✓ | Implement per-SST reference counting, off-heap ownership and deterministic cleanup independently of the manager. | Run the lifetime checks below under the race detector and run the off-heap tests with `go test -asan`. |

- Exercise both build and reopen, with and without a filter. Inject partial
  initialization failures and verify no leaked allocations or descriptors.
- Hold a reader and an iterator while the creator releases its reference.
  Verify both still work. Race independent releases and observe exactly one
  destruction, accounting back at baseline and a file that can be reopened.
- Check transfer without a count change, double release, attempted acquisition
  at zero and allocation-free acquisition and release on a live handle.
