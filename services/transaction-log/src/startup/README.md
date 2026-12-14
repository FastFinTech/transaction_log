# Application startup

Startup will coordinate option parsing, storage validation, deployment identity
and recovery. The current executable prints its version and exits.

## Types and modules

| Type | Responsibility |
| --- | --- |
| [`Options`](crate::configuration::Options) | Parse operator inputs from CLI arguments, environment variables and a caller-supplied document. |
| [`StorageConfiguration`](crate::configuration::StorageConfiguration) | Validate that the absolute storage root refers to an existing directory. |
| [`ApplicationConfiguration`](crate::configuration::ApplicationConfiguration) | Own the validated storage and established clustering settings. |
| [`StorageProvider`](crate::storage::StorageProvider) | Initialize stream directories and read and write persisted settings. |

## Behavior and guarantees

Planned startup will parse operator inputs, validate the configured root and
inspect stored deployment settings before creating directories or publishing
metadata. Existing storage retains its UUID, deployment mode and local node
slot. Fresh storage receives its identity during establishment. Clustered
first publication requires agreement from all members, and command admission
requires reconciled durable histories.

<details>
<summary>Design and maintenance notes</summary>

The configuration types own static validation and hold the resulting values.
Startup must distinguish absent settings from unreadable or invalid metadata,
reject changes to permanent settings, and preserve the stored identity on
restart. The initial inspection is read-only because provider construction
creates stream directories. Publication must honor the storage module's
exclusive ownership and completion rules. See the
[storage metadata operations](crate::storage#provider-metadata-operations) and
[cluster design](https://github.com/FastFinTech/transaction_log/blob/main/CLUSTERING.md#coordinated-operating-sessions).

</details>

## Validation

```powershell
cargo test -p transaction-log --locked configuration
cargo test -p transaction-log --locked storage
cargo run -p transaction-log --locked
```

Configuration tests cover parsing and domain validation. Storage tests cover
metadata persistence and failure handling. The executable run checks version
output.
