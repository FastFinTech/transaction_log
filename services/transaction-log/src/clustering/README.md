# Clustering

The HTTP router serves a node's established UUID, recovered stream checkpoints
and encoded historical record ranges for a fixed-membership cluster. Peer
handshakes, replication and readiness are planned.

## Types and modules

| Item | Responsibility |
| --- | --- |
| [`cluster_routes()`] | Build the HTTP router with the established cluster UUID and shared storage provider. |
| [`ClusterClient`] | Own the shared HTTP transport and the configured URLs for all cluster members. |
| [`MasterClient`] | Expose master-specific operations through a borrowed cluster client. |
| [`ReplicaClient`] | Fetch a replica's stream checkpoint snapshot or historical records through a borrowed cluster client. |
| [`models`] | Define the Serde request and response types shared by the HTTP client and handlers. |
| [`GetStreamCheckpointsRequest`](models::GetStreamCheckpointsRequest) / [`GetStreamCheckpointsResponse`](models::GetStreamCheckpointsResponse) | Identify the cluster and carry a peer's recovered stream checkpoint snapshot. |
| [`HistoricalPullRequest`](models::HistoricalPullRequest) | Identify a cluster and an inclusive record range within one stream. |
| [`Options`](crate::configuration::Options) | Operator inputs for startup. |
| [`ClusteringConfiguration`](crate::configuration::ClusteringConfiguration) | Established deployment settings and the supplied UUID. |
| [`StorageProvider`](crate::storage::StorageProvider) | Read and publish established deployment settings and checkpoints. |

[cluster design](https://github.com/FastFinTech/transaction_log/blob/main/CLUSTERING.md)
records the agreed lifecycle and open questions. The master assigns and saves
the cluster UUID during [startup](crate::startup), and fresh replicas obtain it
from the master's HTTP route. Coordinated operating sessions remain planned.

## Behavior and guarantees

The planned runtime uses one permanent master and exactly two required replicas.
A session requires all three configured members.

### Cluster ID route

[`cluster_routes()`] builds an Axum router for an established master or replica.
The bodyless `GET /cluster/id` request returns HTTP 200 with
`Content-Type: application/json` and a [`GetClusterIdResponse`](models::GetClusterIdResponse)
body containing the established UUID.

```json
{ "cluster_id": "12345678-9abc-def0-1234-56789abcdef0" }
```

The route path allows a fresh replica to address the master before learning its
UUID. Startup serves the route after establishing or validating the node's
configuration. See [startup behavior](crate::startup#behavior-and-guarantees).

### Stream checkpoint snapshot route

The bodyless `GET /cluster/{cluster_id}/checkpoints` reads the published stream
checkpoints after local recovery. The path supplies the cluster ID to
[`GetStreamCheckpointsRequest`](models::GetStreamCheckpointsRequest).

```json
{ "cluster_id": "12345678-9abc-def0-1234-56789abcdef0" }
```

HTTP 200 carries a [`GetStreamCheckpointsResponse`](models::GetStreamCheckpointsResponse)
with the peer's published [`StreamCheckpoint`](crate::streams::StreamCheckpoint)
values in ascending stream ID order. Each checkpoint uses the existing record
ID and byte position representation, including its stream ID.

```json
{
  "checkpoints": [
    {
      "end": {
        "record_id": { "stream_id": 7, "sequence_number": 0 },
        "position": 16
      }
    }
  ]
}
```

`checkpoints` is required. Omitted stream IDs represent empty recovered streams,
so a peer with no recovered records sends `{"checkpoints":[]}`. Sequence zero
identifies a record. The models reject duplicate stream IDs and unknown fields.

| Status | Meaning |
| --- | --- |
| 400 | The cluster UUID in the path is malformed. |
| 404 | The requested cluster UUID differs from the established UUID. |
| 500 | A checkpoint read failed or a decoded checkpoint identifies a different stream from its storage path. |

Startup gives the router its shared [`StorageProvider`](crate::storage::StorageProvider).
The handler checks the requested UUID before reading storage, then reads each
stream's published checkpoint in order. The snapshot carries the values read
from individual files. Lag recovery coordination remains planned.

### Cluster client

`ClusterClient::new` derives the master and replica URLs from the validated
membership. Its `master()` method returns a [`MasterClient`] that borrows the
cluster client. `MasterClient::get_cluster_id()` requests `GET /cluster/id` and
decodes `GetClusterIdResponse` from a JSON body of at most 4 KiB.

`replica1()` and `replica2()` return a borrowed [`ReplicaClient`] for the
selected node. `ReplicaClient::get_stream_checkpoints(cluster_id)` requests
`GET /cluster/{cluster_id}/checkpoints` and decodes
[`GetStreamCheckpointsResponse`](models::GetStreamCheckpointsResponse) from a
JSON body of at most 512 KiB. This limit accommodates a checkpoint for each
of the 4,096 streams in the service's JSON representation.

Both queries send a direct request to the selected hostname on port `8081`,
use a 10-second timeout, and require HTTP 200. Redirect status codes fail the
lookup. Deployment DNS and routing determine which node supplies the response.
Peer authentication and version negotiation remain planned.

### Historical record pull

[`MasterClient`] and [`ReplicaClient`] provide
`pull_historical_records(cluster_id, start, end)`. The request validates that
both `RecordId` values identify the same stream and that the start sequence
is at or before the end sequence. Both endpoints are included.

The bodyless GET uses
`/cluster/{cluster_id}/streams/{stream_id}/records/{start_sequence}/{end_sequence}`
and sends `Accept: application/octet-stream`. An established cluster listener
checks the requested UUID before reading storage and bounds the range by the
stream's published checkpoint. HTTP 200 supplies the requested
[encoded records](transaction_log_exports::record) as `application/octet-stream`.

| Status | Meaning |
| --- | --- |
| 400 | A path parameter is malformed or the sequence range is reversed. |
| 404 | The cluster UUID differs, the stream has no published checkpoint, or the range ends beyond the checkpoint. |
| 500 | Reading the checkpoint or resolving its certified range failed before headers were sent. |

The client returns a [`RecordReader`](transaction_log_exports::RecordReader)
that reads the body incrementally and validates framing and CRC. A storage
failure after headers are sent terminates the body with an error. The caller
verifies the stream ID, sequence continuity, and completeness of the requested
range before accepting the transfer as complete.

Historical pulls have connection and read-stall timeouts. Transfers can
continue while the body makes progress. See
[historical reads](crate::streams#historical-reads-and-live-delivery) for the
storage and streaming boundaries.

<details>
<summary>Design and maintenance notes</summary>

The shared Serde model defines the JSON shape for the handler and client.
`ClusterClient` owns the JSON GET helper. It checks the HTTP status and applies
the operation's body limit with `axum::body::to_bytes` before deserializing the
response. The borrowed clients select the target and response model while
reusing the same HTTP transport. Historical pulls hand the response body to
the record reader directly, leaving record framing to the shared reader.

**Planned session contract.** All three members connect and resynchronize before
command admission. Losing either replica ends the operating session; reconnects
and replacements occur during startup. Recovery must coordinate with command
handlers, stop admission on failure and invalidate handler connections.

Handshakes check application version before cluster negotiation, then the persisted
UUID, shared domain and expected fixed slot. Duplicate active slots, including the
master, are rejected. Local slots intentionally differ, so shared agreement compares
UUID/domain rather than whole membership values. Different DNS names can resolve
to the same process; neither a derived address nor claimed identity proves
authenticated ownership or storage continuity.

Durable acknowledgement, in-flight outcomes, storage reconciliation, authentication
and session recovery remain unspecified. The reusable
[message-io crate](https://github.com/FastFinTech/transaction_log/blob/main/lib/message-io/README.md)
is intended for intermittent gossip/control messages. Application schemas and
connection integration remain planned; the codec performs no version agreement.
Runtime components will own these behaviors separately from the static values.

</details>

## Validation

```powershell
cargo test -p transaction-log --locked clustering
cargo clippy -p transaction-log --all-targets --locked -- -D warnings
cargo fmt --all --check
cargo rustdoc -p transaction-log --bin transaction-log --locked -- -D warnings
```

HTTP tests check the literal JSON object, typed UUID decoding, and rejection of
invalid or oversized response bodies. Checkpoint route tests use loopback HTTP
to exercise sparse responses and error statuses. Replica client tests exercise
both replica endpoints and decoding a full snapshot larger than 4 KiB.
Checkpoint model tests check the literal JSON shapes, including sequence zero
and the empty snapshot. Historical pull tests exercise the route's range and
checkpoint checks and the encoded response. Configuration and storage tests
cover parsed options, validated cluster values and persisted metadata.
