# Index reader

Look up a record's inclusive start or exclusive end in the dense index for one
log file. The reader owns an open index handle and returns typed log locations.
It is available for future use by the historical reader.

## Types and modules

| Type | Responsibility |
| --- | --- |
| [`IndexReader`] | Own the index handle and its paired log file ID, then resolve record boundaries by seeking to individual entries. |
| [`IndexReadError`] | Identify a record assigned to another file or preserve a seek or read error. |

The [index writer] defines the dense entry format. [`RecordStartLocation`] and
[`RecordEndLocation`] pair the decoded log offsets with the requested record ID.

[index writer]: https://github.com/FastFinTech/transaction_log/blob/main/services/transaction-log/src/streams/index_writer/README.md#dense-index-layout
[`RecordStartLocation`]: crate::streams::RecordStartLocation
[`RecordEndLocation`]: crate::streams::RecordEndLocation

## Usage

Open the index paired with a known log file and read both boundaries for one
record. This example uses a two-entry index with exclusive ends of 16 and 35.

```rust
use tokio::fs::File;
use transaction_log::streams::{IndexReader, LogFileId};
use transaction_log_exports::StreamId;

# #[tokio::main(flavor = "current_thread")]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let directory = tempfile::tempdir()?;
# let path = directory.path().join("example.idx");
# tokio::fs::write(&path, [16, 0, 0, 0, 0, 0, 0, 0, 35, 0, 0, 0, 0, 0, 0, 0]).await?;
let file_id = LogFileId::first(StreamId::MIN);
let second = file_id.first_record_id().next();
let mut index = IndexReader::new(File::open(&path).await?, file_id);

let start = index.read_record_start(second).await?;
let end = index.read_record_end(second).await?;
assert_eq!(start.position().get()..end.position().get(), 16..35);
# Ok(())
# }
```

## Behavior and guarantees

[`IndexReader::new`] takes ownership of an open Tokio file without I/O. The caller
supplies the index corresponding to the given log file ID. Each lookup checks
the requested record's stream and assigned file before touching the handle.

| Operation | Log position returned |
| --- | --- |
| [`IndexReader::read_record_start`] for the first assigned record | Byte zero, computed without I/O. |
| [`IndexReader::read_record_start`] for a later record | The exclusive end stored in the preceding entry, returned with the requested record's ID. |
| [`IndexReader::read_record_end`] | The exclusive end stored in the requested record's entry, after its CRC trailer. |

A start can be resolved even when the requested record's own entry is absent.
The caller establishes record availability and the certified readable prefix
using the published checkpoint and paired log. The reader decodes stored offsets
as-is. Record validation, truncation and repair belong to the recovery layer.

[`IndexReadError::DifferentFile`] retains the requested record and the ID of the
open index's paired log file. [`IndexReadError::Io`] retains the underlying
`std::io::Error`. Missing or incomplete entries produce `UnexpectedEof`.

<details>
<summary>Design and maintenance notes</summary>

**File-local ordinals.** The reader uses the shared record-to-file mapping and
the writer's entry width. Index byte addresses are computed from ordinals within
the paired file, so a file after rotation still starts its index at byte zero.
Each eight-byte little-endian entry decodes to a full-width log-file position.

**Cursor ownership.** Lookups borrow the reader mutably because they share one
cursor. A failed or cancelled read can leave the cursor advanced. Each lookup
that needs an entry starts with an absolute seek, so the next lookup can address
its entry independently. [`IndexReader::into_inner`] hands back the file with the
cursor left by the last operation. Use a separately opened handle when another
reader needs an independent cursor.

</details>

## Performance

An indexed boundary takes one absolute seek and one eight-byte read at the Tokio
API. The reader keeps no full-index cache and does constant work regardless of
which entry is requested. These are operation counts. Disk latency and
throughput for these lookups have yet to be measured.

## Validation

From the workspace root, run the focused tests and check the generated Rustdoc.

```powershell
cargo test -p transaction-log --locked streams::index_reader
cargo rustdoc -p transaction-log --bin transaction-log --locked -- -D warnings
```

The focused tests use literal bytes and observable cursor positions to check
file-local address calculations and the first start's no-I/O path. They also
exercise a record assigned to the wrong file, an incomplete entry and a new
lookup after a read error. The service is a binary crate. See the
[stream documentation-test guidance] for running the example against a temporary
library build.

[stream documentation-test guidance]: https://github.com/FastFinTech/transaction_log/blob/main/services/transaction-log/src/streams/README.md#verification-and-performance
