# Application startup

Startup checks the operator's clustering settings against stored deployment
metadata, establishes identity for fresh storage, and serves the cluster ID
endpoint for established clustered nodes. The executable currently prints its
version and exits.

## Types and modules

| Item | Responsibility |
| --- | --- |
| [`startup()`] | Validate or establish local deployment settings and serve the cluster ID endpoint on a clustered node. |
| [`Options`](crate::configuration::Options) | Parse operator inputs from CLI arguments, environment variables and a caller-supplied document. |
| [`StorageConfiguration`](crate::configuration::StorageConfiguration) | Validate that the absolute storage root refers to an existing directory. |
| [`ClusteringMode`](crate::configuration::ClusteringMode) | Represent the requested deployment mode and its validated membership, if clustered. |
| [`ClusteringConfiguration`](crate::configuration::ClusteringConfiguration) | Store the validated deployment mode with its established UUID. |
| [`ClusterClient`](crate::clustering::ClusterClient) | Fetch the cluster UUID from the master for a fresh replica. |
| [`StorageProvider`](crate::storage::StorageProvider) | Initialize stream directories and read and write persisted settings. |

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

Standalone startup returns `Ok(())` after completing the configuration step.
For an established master or replica, startup binds `0.0.0.0:8081` and awaits
the Axum server. Binding occurs after accepting saved settings or publishing fresh
settings. Bind and server errors propagate to the caller. If binding fails after
publication, a later startup can use the published settings and UUID. See the
[cluster ID route](crate::clustering#cluster-id-route).

Clustered command admission requires all three members to connect and reconcile
their durable histories.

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

</details>

## Validation

```powershell
cargo test -p transaction-log --locked startup
cargo test -p transaction-log --locked configuration
cargo test -p transaction-log --locked storage
```

Startup tests cover clustering option validation, publication and restart for
standalone and master storage, and compatibility checks with saved settings.
Configuration tests cover source parsing and field validation. Storage tests
cover directory initialization, metadata reads, persistence, and failure
handling. The clustering module tests the HTTP lookup.
