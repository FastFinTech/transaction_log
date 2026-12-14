# Configuration

Parse operator options, validate the storage root and represent established
clustering settings. These types are available to callers. The executable
currently prints its version and exits.

## Types and modules

| Type | Responsibility |
| --- | --- |
| [`ApplicationConfiguration`] | Own the validated storage and established clustering settings together. |
| [`Options`] | Compose storage and clustering options for one parse. |
| [`ClusteringOptions`] | Read the deployment mode and optional cluster options. |
| [`ClusterOptions`] | Hold the local node name and shared domain before validation. |
| [`StorageOptions`] | Read the configured storage directory. |
| [`StorageConfiguration`] | Own an absolute path checked to refer to an existing directory. |
| [`ClusteringConfiguration`] | Hold the required deployment UUID and mode for persistence. |
| [`ClusteringMode`] | Validate deployment options and represent single-node operation or fixed cluster membership. |
| [`ClusteringModeError`] | Report invalid mode or membership options and preserve nested validation errors. |
| [`ClusterMembership`] | Own the node slot and shared domain and derive peer hostnames. |
| [`NodeName`] | Represent a fixed cluster slot. |
| [`Hostname`] | Own a validated, normalized DNS hostname. |
| [`NodeNameError`] | Preserve the rejected node name. |
| [`HostnameError`] / [`HostnameErrorKind`] | Preserve a rejected hostname and its first validation failure. |

## Usage

```rust
use conf::Conf;
use transaction_log::configuration::{
    ApplicationConfiguration, ClusteringConfiguration, ClusteringMode, Options,
    StorageConfiguration,
};

let options = Options::try_parse_from(
    [
        "transaction-log", "--cluster-mode", "single",
        "--storage-directory", ".",
    ],
    [] as [(&str, &str); 0],
)?;
let storage = StorageConfiguration::try_from(options.storage())?;
let clustering: ClusteringConfiguration = serde_json::from_str(
    r#"{"cluster_id":"12345678-9abc-def0-1234-56789abcdef0","clustering_configuration":"single"}"#,
)?;
let configuration = ApplicationConfiguration::new(storage, clustering);

assert!(configuration.storage().root_directory().is_absolute());
assert_eq!(configuration.clustering().mode(), &ClusteringMode::Single);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Behavior and guarantees

[`ApplicationConfiguration::new()`] takes ownership of the two validated
subsystem configurations. Construction simply stores the supplied values, and
the accessors borrow them.

CLI values take precedence over environment variables and any document supplied
by the caller. `Options` exposes storage and clustering through
read-only accessors. Parsing leaves the path and clustering strings ready for
subsystem validation.

| Document field | CLI flag | Environment variable | Input rule |
| --- | --- | --- | --- |
| `storage_directory` | `--storage-directory` | `TL_STORAGE_DIRECTORY` | Defaults to `./data` on Windows and `/data` elsewhere. |
| `mode` | `--cluster-mode` | `TL_CLUSTER_MODE` | Required deployment mode. |
| `cluster.my_node_name` | `--cluster-my-node-name` | `TL_CLUSTER_MY_NODE_NAME` | Required when the cluster group is present. |
| `cluster.cluster_domain` | `--cluster-domain` | `TL_CLUSTER_DOMAIN` | Required when the cluster group is present. |

Supplying either cluster field or including a `cluster` object in a document
activates the group and requires both values.

[`StorageConfiguration`] resolves the path against the working directory and
checks its metadata during `TryFrom<&StorageOptions>`. The root must already be
a directory. An empty directory is valid, and conversion leaves its contents
untouched.

<details>
<summary>Design and maintenance notes</summary>

Flattening the subsystem structs keeps `storage_directory` and `mode` at the
top level of caller-supplied documents. [`ClusterOptions`]
defines the nested `cluster` object. Its two required fields can be supplied
from different sources in the same parse.

The storage check follows symlinks to verify the directory but retains the
absolute configured path. It reports the original I/O error for a path that
cannot be resolved or inspected, and `NotADirectory` for a non-directory
target. Later filesystem operations still handle changes to the directory
after validation.

</details>

### Clustering settings

`TryFrom<&ClusteringOptions>` converts operator inputs to [`ClusteringMode`].
Mode names are `single` and `cluster`, case-sensitive after trimming. Single
mode rejects cluster options. Cluster mode requires the group and validates
its local slot and domain through [`NodeName`] and [`Hostname`].

[`ClusteringConfiguration`] requires a `cluster_id` UUID in both modes. A
cluster also has a validated local node slot and shared DNS domain.
[`StorageProvider`](crate::storage::StorageProvider) reads and writes this type
directly. [Startup](crate::startup) checks the validated mode against saved
settings and assigns a UUID for fresh standalone storage. Establishing and
confirming a shared cluster UUID requires peer coordination.

<details>
<summary>Design and maintenance notes</summary>

The private `mode` field is serialized as `clustering_configuration` so this
model uses the current `clustering.json` representation. Single mode encodes as
`"single"`. Cluster mode encodes as a `cluster` object containing `my_node_name`
and `cluster_domain`. Serde applies the [`ClusterMembership`] field validators
on read and rejects missing, duplicate, or unknown membership fields.

</details>

### Cluster membership

[`ClusterMembership`] pairs a local [`NodeName`] with a shared [`Hostname`]. The
slots are `master`, `replica-1`, and `replica-2`. Node names are case-sensitive
after trimming. The membership derives the master role from its slot and
formats a peer address by prefixing a slot to the shared domain.

Hostname parsing trims surrounding whitespace, lowercases ASCII, and preserves
an optional final root dot. Labels are 1–63 ASCII bytes and contain letters,
digits, or hyphens with alphanumeric boundaries. A hostname may contain at
most 253 bytes before the optional root dot. IP literals are rejected.

<details>
<summary>Design and maintenance notes</summary>

The persisted model and its membership validators share
`clustering_configuration.rs`, where the format and validation rules can be
reviewed together.

Serde uses the node-name and hostname parsers, keeping the same rules for
stored values and values constructed directly. Both errors preserve the
original input. Hostname errors also carry a typed reason, with zero-based
label indexes and byte offsets measured in the trimmed input.

Membership owns the domain string and formats each peer address on demand.
Formatting performs string construction only. DNS resolution and checking the
derived name's total length are separate concerns. The final dot remains part
of domain equality because it affects resolver behavior.

</details>

## Validation

```powershell
cargo test -p transaction-log --locked configuration::options
cargo test -p transaction-log --locked configuration::storage_configuration
cargo test -p transaction-log --locked configuration::clustering_configuration
cargo rustdoc -p transaction-log --bin transaction-log --locked -- -D warnings
```

The parser test combines CLI arguments, environment values, and a document to
check that the app's flattened source layout feeds both subsystem inputs. Storage
tests cover relative resolution, existing empty directories, missing paths,
and file targets. Independent JSON fixtures check the clustering record in both
modes. Invalid UUID and membership fixtures exercise the deserialization boundary.
Mode and membership tests cover option conversion, field parsing, role derivation,
and peer names. Node-name and hostname tests check parse failures, bounds,
normalization, and error details.
