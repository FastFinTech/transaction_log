# Application startup

Startup checks the operator's clustering settings against stored deployment
metadata and establishes identity for fresh storage. It then recovers local
streams and serves the cluster ID and checkpoint endpoints on clustered nodes.
The executable currently prints its version and exits.

## Types and modules

| Item | Responsibility |
| --- | --- |
| [`startup()`] | Confirm local deployment settings, recover local streams, and serve cluster metadata on clustered nodes. |
| [`Options`](crate::configuration::Options) | Parse operator inputs from CLI arguments, environment variables and a caller-supplied document. |
| [`StorageConfiguration`](crate::configuration::StorageConfiguration) | Validate that the absolute storage root refers to an existing directory. |
| [`ClusteringMode`](crate::configuration::ClusteringMode) | Represent the requested deployment mode and its validated membership, if clustered. |
| [`ClusteringConfiguration`](crate::configuration::ClusteringConfiguration) | Store the validated deployment mode with its established UUID. |
| [`ClusterClient`](crate::clustering::ClusterClient) | Fetch the cluster UUID from the master for a fresh replica. |
| [`StorageProvider`](crate::storage::StorageProvider) | Initialize stream directories and read and write persisted settings. |
| [`StreamInitializer`](crate::streams::StreamInitializer) | Recover one stream and prepare its active log/index pair. |
| [`InitializedStream`](crate::streams::InitializedStream) | Own one recovered stream's append-ready log and index. |

## Behavior and guarantees

[`startup()`] first parses CLI arguments and environment variables, then converts
the storage options to [`StorageConfiguration`] and constructs a
[`StorageProvider`]. The provider initializes stream directories and then reads
`clustering.json`. Startup interprets the clustering options as a
[`ClusteringMode`] before checking how to proceed. Parsing, validation, and
storage errors propagate to the caller. Only an absent published file enters
the fresh-storage branch.

Mode names are `single` and `cluster`, case-sensitive after trimming. Single
mode rejects cluster options. Cluster mode requires both a local node slot and
a shared domain, which the configuration value types validate.

When settings exist, the configured deployment mode must match. A cluster also
requires the saved local slot and the same normalized domain. A changed domain
requires coordinated validation, which is pending. The saved settings and UUID
stay as written. An established replica uses its saved UUID.

For fresh standalone or master storage, startup generates a version 4 UUID and
saves it with the local settings. For fresh replica storage, startup uses a
[`ClusterClient`] to fetch the master's UUID and then saves it with the replica's
local settings. If lookup fails, startup returns the error before publication,
leaving the replica eligible to retry on a later start. See the
[cluster client](crate::clustering#cluster-client) for the lookup contract.

### Local stream recovery

After confirming local settings, startup runs one Tokio task per stream using
[`StreamInitializer`] and collects a `Vec<InitializedStream>` in ascending
stream ID order. Unused streams receive empty file pairs. The vector owns both
files for each of the 4,096 streams, for a total of 8,192 open handles.

Startup waits for every recovery task before reporting an error or moving on
with the full vector. Other tasks may complete repairs or publish checkpoints
even when one task fails. Callers supply exclusive access to the storage root
and inherit the [storage durability contract](crate::storage#configuration-and-ownership).

Standalone startup completes after local recovery and returns the vector.

### Clustered startup

After local recovery, an established master or replica binds `0.0.0.0:8081`
and awaits the Axum server with the recovered file pairs open. The router
shares startup's storage provider and reads published checkpoints for the
checkpoint route. Startup returns the vector when the server finishes
successfully. Bind and server errors propagate to the caller. A later startup
can use the published settings and UUID after a bind failure. See the
[cluster ID route](crate::clustering#cluster-id-route) and the
[checkpoint snapshot route](crate::clustering#stream-checkpoint-snapshot-route).

Peer-history reconciliation remains a separate planned stage for command
admission that needs all three members' durable histories.

<details>
<summary>Design and maintenance notes</summary>

Startup interprets the combination of clustering options and delegates field
validation to the node-name and hostname types. The saved-settings branch
checks compatibility without writing a record. The first-establishment branch
publishes the record returned by successful establishment. Directory
initialization completes before the read, so its directories may remain after
a metadata or configuration error. Callers must arrange exclusive storage
access for establishment and honor the publication completion rules. See the
[storage metadata operations](crate::storage#provider-metadata-operations) and
[cluster design](https://github.com/FastFinTech/transaction_log/blob/main/CLUSTERING.md#coordinated-operating-sessions).

The recovery function borrows startup's `Arc<StorageProvider>` and clones the
`Arc` once for each task. The tasks share the provider and each recovers a
distinct stream. The returned streams own their files independently of the
provider.

</details>

## Validation

```powershell
cargo test -p transaction-log --locked startup
cargo test -p transaction-log --locked configuration
cargo test -p transaction-log --locked storage
```

Startup tests cover clustering option validation, local identity publication,
and compatibility checks with saved settings on restart.
Configuration tests cover source parsing and field validation. Storage tests
cover directory initialization, metadata reads, persistence, and failure
handling. The clustering module tests the HTTP lookup.
