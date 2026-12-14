# Application startup

Startup checks the operator's clustering settings against stored deployment
metadata and establishes identity for fresh standalone storage. The executable
currently prints its version and exits.

## Types and modules

| Item | Responsibility |
| --- | --- |
| [`startup()`] | Validate the requested deployment against storage and establish a standalone identity when needed. |
| [`Options`](crate::configuration::Options) | Parse operator inputs from CLI arguments, environment variables and a caller-supplied document. |
| [`StorageConfiguration`](crate::configuration::StorageConfiguration) | Validate that the absolute storage root refers to an existing directory. |
| [`ClusteringMode`](crate::configuration::ClusteringMode) | Validate deployment mode and any required membership settings before identity is assigned. |
| [`ClusteringConfiguration`](crate::configuration::ClusteringConfiguration) | Store the validated deployment mode with its established UUID. |
| [`StorageProvider`](crate::storage::StorageProvider) | Initialize stream directories and read and write persisted settings. |

## Behavior and guarantees

[`startup()`] first parses CLI arguments and environment variables, then converts
the storage options to [`StorageConfiguration`] and constructs a
[`StorageProvider`]. The provider initializes stream directories and then reads
`clustering.json`. Startup validates the requested [`ClusteringMode`] before
checking how to proceed. Parsing, validation, and storage errors propagate to
the caller. Only an absent published file enters the fresh-storage branch.

When settings exist, the configured deployment mode must match. A cluster also
requires the saved local slot and the same normalized domain. A changed domain
requires coordinated validation, which is pending. The saved settings and UUID
stay as written.

For fresh standalone storage, startup generates and publishes a version 4 UUID
with the standalone settings. Fresh clustered storage returns an error before
publication. The master can generate a proposed UUID, and replicas derive the
master's hostname for the pending identity lookup. First clustered publication
requires agreement from all three members.

`Ok(())` marks completion of the configuration step. Command admission depends
on further startup work, including reconciliation of durable histories.

<details>
<summary>Design and maintenance notes</summary>

The configuration types own static validation. Startup owns the comparison and
publication decisions because it has both validated inputs and the stored
record. Directory initialization completes before the read, so its directories
may remain after a metadata or configuration error. Callers must arrange
exclusive storage access for establishment and honor the publication completion
rules. See the
[storage metadata operations](crate::storage#provider-metadata-operations) and
[cluster design](https://github.com/FastFinTech/transaction_log/blob/main/CLUSTERING.md#coordinated-operating-sessions).

The replica passes the derived master hostname to `get_cluster_id_from_master_node`.
The async stub returns an explicit error in place of the expected UUID. The future
exchange must establish the master's identity before accepting a UUID. Receiving
a UUID still leaves the all-member agreement step before publication.

</details>

## Validation

```powershell
cargo test -p transaction-log --locked startup
cargo test -p transaction-log --locked configuration
cargo test -p transaction-log --locked storage
```

Startup tests exercise local establishment and compatibility checks with saved
settings. Configuration tests cover parsing and static validation. Storage tests
cover directory initialization, metadata reads, persistence, and failure handling.
