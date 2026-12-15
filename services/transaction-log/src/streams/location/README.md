# Stream locations

Identify a stream's log files, track record byte boundaries, and split a record
range into the portions needed from each file. These typed values support indexed
appends, recovery and [historical reads](crate::streams#historical-reads-and-live-delivery).

## Types and modules

| Type or constant | Responsibility |
| --- | --- |
| [`LogFileNumber`] / [`LogFileNumberError`] | Represent a checked file number and report rejected raw numbers. |
| [`LogFileId`] / [`LogFileIdBoundsError`] | Combine stream and file identities, map assigned record ranges, and enumerate matching files. |
| [`LogFileRecordId`] | Identify a record by its assigned file and zero-based index within that file. |
| [`LogFileRecordIndex`] / [`LogFileRecordIndexError`] | Represent a checked zero-based record index and retain rejected raw values. |
| [`RECORDS_PER_FILE`] | Assign 100,000 consecutive sequence positions to each ordinary log file. |
| [`LogFileOffset`] | Distinguish a byte offset within a log file from a length, record count or index-file offset. |
| [`RecordStartLocation`] | Pair a record ID with its inclusive byte start. |
| [`RecordEndLocation`] | Pair a record ID with its exclusive byte end, after the CRC trailer. |
| [`RecordLocationRange`] / [`RecordLocationRangeError`] | Check the relationship between outer endpoints and enumerate the required file portions. |
| [`LogFileRange`] | Identify a log file and describe an explicit byte span, prefix, postfix or the whole file. |

[`RecordId`](transaction_log_exports::RecordId) and
[`RecordLength`](transaction_log_exports::RecordLength) come from the shared
record layer. Physical paths belong to [`storage`](crate::storage); the enclosing
[`streams`](crate::streams) module coordinates appends, validation and recovery.

## Usage

Get a record's assigned file and index from its ID. With a resolved byte offset
and the encoded length, derive its exclusive end.

```rust
use transaction_log::streams::{
    LogFileOffset, LogFileRecordId, LogFileRecordIndex, RecordLocationRange, RecordStartLocation,
};
use transaction_log_exports::{RecordId, RecordLength, SequenceNumber, StreamId};

let id = RecordId::new(StreamId::new(42)?, SequenceNumber::new(100_123));
let index = LogFileRecordIndex::from(id);
assert_eq!(index, LogFileRecordIndex::from(id.sequence_number()));
assert_eq!(index.get(), 123);

let file_record_id = LogFileRecordId::from(id);
assert_eq!(file_record_id.log_file_id().file_number().get(), 1);
assert_eq!(file_record_id.index(), index);
assert_eq!(RecordId::from(file_record_id), id);

let start = RecordStartLocation::new(id, LogFileOffset::new(4_096));
let end = start.to_end(RecordLength::new(2_064)?);

assert_eq!(start.log_file_id().file_number().get(), 1);
assert_eq!(end.record_id(), id);
assert_eq!(end.offset().get(), 6_160);

let range = RecordLocationRange::new(start, end)?;
assert_eq!(range.iter().count(), 1); // Equal record IDs describe one whole record.
# Ok::<(), Box<dyn std::error::Error>>(())
```

The example supplies illustrative metadata. Constructing these values checks
numeric domains and range relationships; it does not read storage or prove that
the record exists at the supplied offset.

<details>
<summary>Design and maintenance notes</summary>

**Ranges spanning files.** A request from sequence 99,998 through 300,001 needs
file zero's postfix, files one and two, then file three's prefix. The outer byte
offsets belong to different files, so the final offset can be smaller:

```rust
use transaction_log::streams::{
    LogFileId, LogFileNumber, LogFileOffset, LogFileRange, RecordEndLocation, RecordLocationRange,
    RecordStartLocation,
};
use transaction_log_exports::{RecordId, SequenceNumber, StreamId};

let id = |sequence| RecordId::new(StreamId::MIN, SequenceNumber::new(sequence));
let start = RecordStartLocation::new(id(99_998), LogFileOffset::new(6_000_000));
let end = RecordEndLocation::new(id(300_001), LogFileOffset::new(128));
let range = RecordLocationRange::new(start, end)?;
let portions: Vec<_> = range.iter().collect();
let file = |number| LogFileId::new(StreamId::MIN, LogFileNumber::new(number).unwrap());

assert_eq!(portions, [
    LogFileRange::FilePostfix {
        file_id: file(0),
        start_offset: LogFileOffset::new(6_000_000),
    },
    LogFileRange::EntireFile { file_id: file(1) },
    LogFileRange::EntireFile { file_id: file(2) },
    LogFileRange::FilePrefix {
        file_id: file(3),
        end_offset: LogFileOffset::new(128),
    },
]);
# Ok::<(), transaction_log::streams::RecordLocationRangeError>(())
```

Collecting makes the four results easy to inspect here. Callers can consume the
iterator one file at a time without allocating a list. The historical reader
resolves those file ends from the dense index. The explicit final end stays
fixed even if newer records are appended after the request is resolved.

</details>

## Behavior and guarantees

### Assigned sequence ranges

Each file belongs to one stream and is assigned 100,000 consecutive sequence
positions, anchored at zero. [`LogFileId::from_record_id`] maps a record to its
file by dividing the sequence number by [`RECORDS_PER_FILE`].

| File number | First assigned sequence | Last assigned sequence |
| ---: | ---: | ---: |
| 0 | 0 | 99,999 |
| 1 | 100,000 | 199,999 |
| 2 | 200,000 | 299,999 |

[`LogFileRecordId`] keeps the assigned file and index together in private fields.
Construct it with `LogFileRecordId::from(record_id)`. `log_file_id()` returns the
assigned file ID and `index()` returns a [`LogFileRecordIndex`]. Read the raw
zero-based `u64` from the typed index with `get()`.
`RecordId::from(file_record_id)` recovers the original stream ID and sequence
number. Both conversions are infallible and use identity metadata alone. Storage
and recovery establish whether the record exists on disk.

`LogFileRecordIndex::from(sequence_number)` and
`LogFileRecordIndex::from(record_id)` compute the index in the naturally assigned
file. Both conversions are infallible because the sequence determines the index.
An index describes a position within its file. Use `LogFileRecordId` to keep the
assigned file ID with the index when both are needed.

[`LogFileRecordIndex::new`] accepts a raw index in `0..RECORDS_PER_FILE`.
For an index outside that range, [`LogFileRecordIndexError::value`] returns the
rejected number. The index's numeric ordering describes record order within
the same file.

`first_record_id()` and `last_record_id()` describe assigned endpoints, including
for a partial or nonexistent file. `LogFileId::first(stream)` means logical file
zero. [`LogFileId::iter_to`] includes both endpoints and returns
[`LogFileIdBoundsError`] for different streams or reversed file numbers.

<details>
<summary>Design and maintenance notes</summary>

**Mapping and layout.** The fixed divisor determines storage identities, so
changing it or the sequence-zero anchor changes the storage layout. It is not a
per-process tuning parameter. `RECORDS_PER_FILE` has one authoritative definition
alongside `LogFileNumber`; the exports crate's `SequenceNumber` still accepts every
`u64`, independently of this application grouping policy.

```text
file_number = sequence_number / RECORDS_PER_FILE
record_index = sequence_number % RECORDS_PER_FILE
first_sequence = file_number * RECORDS_PER_FILE
last_sequence = min(first_sequence + RECORDS_PER_FILE - 1, u64::MAX)
inclusive_count_through_record = record_index + 1
```

A completed file contains the assigned consecutive records in order. Merely
counting 100,000 arbitrary records is insufficient. The indexed writer checks
stream and sequence on append, and the indexed validator checks them during
recovery; identity values alone cannot establish file completeness.

**Numeric validity.** `LogFileNumber` is a read-only `u64` wrapper with bounds
`MIN = 0` and `MAX = u64::MAX / RECORDS_PER_FILE`, or 184,467,440,737,095. This
permits 184,467,440,737,096 file identities per stream. The cap proves that each
file has at least one representable sequence and that its first sequence fits
in `u64`.

`new(raw)` and `TryFrom<u64>` reject out-of-domain numbers without clamping or
truncation; `LogFileNumberError::value()` retains the rejected input. Conversion
from `SequenceNumber` is infallible because division establishes the bound.
`get()` and conversion into `u64` expose the validated value. Decimal display
forwards formatting options, including the zero padding used by storage paths.
The wrapper preserves the native size and alignment of `u64`.

`LogFileId::new` combines already-valid identifiers without repeated validation.
`stream_id()` and `file_number()` return typed copies. IDs are `Copy`, equatable
and hashable, with no ordering traits: file order is meaningful only after stream
agreement. `iter_to` checks that agreement and owns its inclusive bounds.

The crate-private `record_count_through(record_id)` adds one to the zero-based
index to count through the record in its assigned file. The record ID supplies
the file assignment directly.

**Numeric exhaustion.** The last two representable ranges are:

| File number | First sequence | Last sequence |
| ---: | ---: | ---: |
| 184,467,440,737,094 | 18,446,744,073,709,400,000 | 18,446,744,073,709,499,999 |
| 184,467,440,737,095 | 18,446,744,073,709,500,000 | 18,446,744,073,709,551,615 (`u64::MAX`) |

The final numeric range has 51,616 representable positions. Its assigned last ID
is capped at `SequenceNumber::MAX`; that getter does not declare the shortened
file complete or sealed. Exhaustion is operationally unreachable at the intended
write rate, and no special terminal-file lifecycle is part of the current contract.
Existing successors panic at exhaustion in debug and release instead of wrapping.
`LogFileNumber::next` checks its domain cap, and `LogFileId::next` delegates while
preserving the stream. Iteration stops before requesting its last file's successor
and stays exhausted afterward, including at the numeric maximum.

</details>

### Log-file byte offsets

[`LogFileOffset`] preserves every `u64` offset, including values above 4 GiB.
`START` means byte zero; `new(raw)` and `get()` store and expose the value without
I/O or storage validation. An offset carries no file identity or endpoint role.
Its numeric ordering has file-order meaning only when the file is known to match.

[`LogFileOffset::advance`] adds the total encoded record length within the same
file. It leaves the original offset unchanged and panics if the sum overflows
`u64` in either debug or release builds.

<details>
<summary>Design and maintenance notes</summary>

**Offsets and lengths.** An encoded record length has protocol bounds. A log-file
offset can exceed 4 GiB because a file contains many variable-length records.
The distinct types prevent accidentally substituting a length, record count or
file number for an offset. Index-entry values are log offsets, while addresses
within the index file remain separate `u64` offsets.

The `const` arithmetic method takes a validated `RecordLength`. Callers supply
the actual encoded length of the intended record and use `get()` to extract raw
offsets at file I/O and index-encoding boundaries.

A raw offset cannot establish a readable extent or record boundary. The type
therefore accepts all `u64` values, and enclosing endpoint/range types establish
roles and relationships. Its transparent native layout does not define a file
encoding.

</details>

### Record endpoints

A start is inclusive, and an end is exclusive: it points just after the record's
CRC trailer. Both retain the ID of that record, expose read-only `record_id()` and
`offset()` getters, and derive `log_file_id()` from the ID.

| Operation | Result |
| --- | --- |
| `RecordStartLocation::new(id, offset)` / `RecordEndLocation::new(id, offset)` | Store supplied metadata without checking it against storage. |
| `start.to_end(length)` | Keep the same record ID and file; add its full encoded length to the byte start. |
| `end.next_record_start()` | Advance the record ID; keep the end offset in the same file or reset to zero in the next file. |

A file's last record ends in that same file. `to_end` takes the current record's
actual encoded length and inherits the offset overflow contract.
`next_record_start` inherits the sequence exhaustion contract.

<details>
<summary>Design and maintenance notes</summary>

**Resolving a boundary.** A start lookup uses the preceding record's
[dense-index entry](https://github.com/FastFinTech/transaction_log/blob/main/services/transaction-log/src/streams/index_writer/README.md#dense-index-layout),
or zero for the first record in a file. The start's ID still identifies the
requested record. An end lookup uses that record's own index entry. No redundant
file ID or path is stored alongside the record ID.

`to_end` delegates byte arithmetic to `LogFileOffset::advance`. The validator and
indexed writer use that calculation for index offsets and progress. Advancing
the sequence and handling rotation belong to `next_record_start`. After rotation
the new start records byte zero, and the previous end retains the prior file's
length.

**Type roles and storage validity.** Separate endpoint types prevent swapped
range arguments without implicit conversions. Infallible endpoint constructors
retain the resolver's result; a partial numeric check could not prove its
agreement with storage. The full relationship belongs to the layer that reads
and validates file/index contents. A location alone does not establish record
existence, CRC validity or durability, and is not a recovery checkpoint.

</details>

### Record location ranges

[`RecordLocationRange::new`] accepts an inclusive first record and inclusive last
record, represented by their outer byte boundaries. Equal IDs describe one whole
record. It rejects different streams, decreasing sequences, a zero end offset,
and an end at or before the start within the same file.

Its [`iter()`](RecordLocationRange::iter) yields [`LogFileRange`] values in
file-number order. Each variant carries its `file_id` and any explicit offsets.
Use [`LogFileRange::log_file_id`] to get the ID regardless of the variant.

| Part of the request | Portion | Byte boundaries |
| --- | --- | --- |
| Both endpoints in one file | `FileRange` | Explicit `start..end`. |
| First of multiple files | `FilePostfix` | Explicit start through the file's validated record end. |
| Intermediate file | `EntireFile` | Zero through the file's validated record end. |
| Last of multiple files | `FilePrefix` | Zero through the explicit exclusive end. |

Offsets are relative to their own files. Subtracting endpoints from different
files does not give the transfer size. Unspecified file ends require validated
storage metadata; physical EOF alone is insufficient. Owning a range keeps no
files open and does not protect them from retention, replacement or truncation.

<details>
<summary>Design and maintenance notes</summary>

**Structural validation.** Matching streams and ordered record IDs establish the
file order. For a single file, the constructor compares the two supplied byte
offsets. For multiple files, it checks the last file's end against zero,
independently of the first file's start. `InvalidByteSpan` retains the affected
file and both typed offsets, which appear in decimal in diagnostics.
The other error variants retain the conflicting stream IDs or sequences.

These checks establish the relationships required for enumeration, but do not
match offsets to encoded sizes, readable file extents or actual record boundaries.
A directly constructed `LogFileRange` stores the supplied file ID and explicit
offsets. Its owner must establish that they describe a valid span of that file.

**Explicit and unresolved bounds.** The iterator preserves both outer offsets,
even if they coincide with whole-file boundaries. Two adjacent files need no
`EntireFile` item. One record needs only a `FileRange`, so there is no separate
single-record location type. An empty result belongs outside this nonempty range
model; sequence zero is never a sentinel. A single-file span can contain many
records and exceed the maximum encoded length of one record.

Intermediate byte ends stay unresolved because a record count does not determine
a file's length. The historical reader looks up the last assigned record's
exclusive end in the dense index for each of these files. The final end remains
bounded by the supplied endpoint even when newer records exist.

The range stores only two endpoints and exposes them through copy getters;
inspection of IDs, files and offsets stays on those endpoint types. Iteration
owns copies, advances one file per item, stops before the last successor, and
remains exhausted. File operations belong to the historical reader, which
preserves the resolved readable boundaries when consuming the range.
Coordination of live read/write handles remains future integration work.

</details>

### Metadata serialization

`LogFileNumber` and `LogFileOffset` serialize as integers. `LogFileId` uses named
`stream_id` and `file_number` fields. Record endpoints serialize as objects
with `record_id` and `offset` fields.

```json
{"record_id":{"stream_id":42,"sequence_number":99999},"offset":6553500000}
```

Deserialization validates identifier domains and rejects missing, duplicate or
unknown object fields. Offsets retain their full `u64` range without checking
storage. [`RecordLocationRange`] has no Serde implementation; its constructor
establishes endpoint relationships.

<details>
<summary>Design and maintenance notes</summary>

**Preserving validity through decoding.** `LogFileNumber` deserializes through its
checked `u64` conversion. Transparent decoding there would bypass its upper bound.
`LogFileId` can derive Serde because each typed field establishes its own numeric
validity; a separate temporary representation or custom parser is unnecessary.
For example, its JSON shape is `{"stream_id":42,"file_number":1234}`.

`LogFileOffset` can use transparent Serde because every `u64` is representable
metadata. It preserves a numeric endpoint field without wrapping it in another
object. Endpoint decoding delegates to the nested `RecordId` and typed offset.
It adds no checks to constructors or getters. Decoding an end offset of zero
does not establish a valid record end.

The enclosing field or Rust type establishes a start/end role; the serialized
object has no role tag. Rust's distinct types prevent accidental role swaps in
code, but cannot make arbitrary serialized metadata trustworthy. These
format-independent Serde contracts do not change the eight-byte dense-index
entries, record encoding or compiler-selected native layouts.

</details>

## Performance

Location values are fixed-size `Copy` metadata. Record-to-file lookup is direct
arithmetic, independent of directory scans or record byte lengths. Construction
and getters do constant work without allocation or I/O; range iteration uses
constant memory and advances one file per item.

Raw numeric validation occurs at construction or deserialization. Typed getters
reuse those invariants, and sequence-to-file conversion proves its bound through
division. These are implementation properties; no storage-throughput measurement
is claimed. Measurements of file operations remain future work.

## Validation

From the workspace root:

```powershell
cargo test -p transaction-log --locked streams::location
cargo test -p transaction-log --release --locked streams::location
cargo clippy -p transaction-log --all-targets --locked -- -D warnings
cargo fmt --all --check
cargo rustdoc -p transaction-log --bin transaction-log --locked -- -D warnings
```

The service is a binary crate, so ordinary Cargo tests skip its documentation
examples. The
[stream documentation-test guidance](https://github.com/FastFinTech/transaction_log/blob/main/services/transaction-log/src/streams/README.md#verification-and-performance)
describes checking them with `rustdoc --test` against a temporary library build.

<details>
<summary>Design and maintenance notes</summary>

Independent literal fixtures keep a mistaken divisor, offset calculation or
iterator from redefining its own expected results. The existing coverage includes:

| Contract | What the tests establish |
| --- | --- |
| File-number domains and mapping | Raw rejection, sequence conversion, assigned ranges, stream preservation, display/zero padding, native layout and checked successors. |
| Inclusive file enumeration | Equal and multiple bounds, different-stream/reversed-range errors, lazy traversal and repeated exhaustion. |
| Offset arithmetic | Full-width offsets above 4 GiB, minimum/maximum record lengths, unchanged originals, const use, exact maximum results and checked overflow. |
| Endpoint identity and rotation | Inclusive starts and exclusive ends preserve their records; only the next-start operation resets to zero across a file boundary. |
| `to_end` | Literal expected offsets and IDs for records in different files, nonzero/high offsets, both stream limits and checked offset overflow. |
| Range validation and portions | Single records, partial single-file requests, every multi-file role, adjacent/exact boundaries, independently sized endpoint files and each typed rejection. |
| Large ranges | A full-domain test consumes only a few items, establishing lazy enumeration without a file list; existing numeric-end tests establish termination. |
| Serde metadata | Literal field shapes, integer/domain limits, propagated constructor errors, missing/duplicate/unknown fields, invalid numeric types, truncation and trailing garbage. |
| Diagnostics and type separation | Full-width offsets remain readable in errors; compile-fail examples reject swapped endpoint roles and lengths supplied as offsets. |

Accepting raw offset limits during decoding protects the distinction between
metadata representation and storage validation. JSON fixtures also establish that
typed offsets retain the original numeric field shape. Debug and release checks
exercise explicit arithmetic guards in both profiles. The examples cover ordinary
use and compile-time restrictions; these tests make no claim about file existence,
read availability or durable storage.

</details>
