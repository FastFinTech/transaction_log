# Application startup

Load and validate the configuration for the current service invocation. The
executable calls this step before printing its version.

## Types and modules

| API | Responsibility |
| --- | --- |
| [`load_configuration()`] | Load process inputs and validate the settings before startup proceeds. |
| [`ApplicationConfiguration`] | Own the validated storage and clustering settings with read-only accessors. |

## Usage

```sh
cargo run -- --cluster-mode single --storage-directory ./data
```

## Behavior and guarantees

The loader reads arguments and environment variables. Arguments take precedence.
It validates clustering mode, node slot and domain using the clustering model.
It resolves the storage root to an absolute path without opening it.

The argument parser handles help and reports input-loading errors before domain
validation. Semantic and path resolution errors propagate to the executable.
Comparing settings against persisted metadata is the next startup step.

<details>
<summary>Design and maintenance notes</summary>

Startup combines owned inputs from [raw configuration](crate::raw_configuration)
with the existing [clustering configuration](crate::clustering::configuration)
and [storage configuration](crate::storage::StorageConfig) validators. Each
subsystem owns its static rules. The result retains both validated values so a
later step can compare settings against the configured storage root. It carries
no established identity or readiness state.

</details>

## Validation

```powershell
cargo test -p transaction-log --locked configuration
cargo run -p transaction-log --locked -- --help
cargo run -p transaction-log --locked -- --cluster-mode single
```

The configuration tests cover source precedence and semantic errors. The CLI
commands exercise the executable's help and successful loading paths.
