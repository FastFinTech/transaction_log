# Transaction Log service

The application crate combines storage and stream operations with a minimal
executable scaffold. It is intended as a cloud transaction-log service for
applications on private networks, storing generic opaque records. Record
persistence and per-stream recovery are implemented. The executable currently
prints its version and exits.

## Types and modules

| Module | Responsibility |
| --- | --- |
| [`startup`] | Establish local identity, recover local streams, and run the cluster ID listener for clustered nodes. |
| [`configuration`] | Operator options and validated storage and clustering settings. |
| [`storage`] | Directory layout, file acquisition, discovery, removal and metadata persistence. |
| [`streams`] | Typed locations, ordered paired appends, recovery and checkpoint advancement. |
| [`clustering`] | Cluster ID HTTP endpoint for fixed-membership deployments. |
| [`messages`] | Scaffold for application gossip/control schemas and exchanges. |

## Usage

From the workspace root:

```sh
cargo run --locked --bin transaction-log
```

This prints `Transaction Log v<version>`. See [`configuration`] for an example
that parses options and assembles an application configuration.

## Behavior and guarantees

[`configuration::Options`] can parse CLI arguments, environment variables and
a caller-supplied document. [`storage::StorageProvider`] reads and writes
established [`configuration::ClusteringConfiguration`] records and stream
checkpoints. [`startup`] checks stored settings, creates a UUID for fresh
standalone and master deployments, and obtains the master's UUID for a fresh
replica. After confirming local settings, startup recovers every stream in
parallel. A standalone node returns the active file pairs at that point. A
clustered node first serves the cluster ID endpoint with its recovered pairs
open. Peer-history reconciliation and executable integration remain planned.

The planned writer protocol grants a connected application write access to
selected streams and reports their advancing checkpoints once per second. It
does not send an acknowledgement for each individual write. If the service
encounters an error, it crashes and attempts best-possible recovery. The writer
application then restarts and reloads its state from the transaction log,
resynchronizing from all data saved there; only the tiny tail that was not saved
before the crash may be lost. This protocol and restart lifecycle are not
implemented.

<details>
<summary>Design and maintenance notes</summary>

**Version ownership.** Cargo embeds the inherited workspace package version at
compile time through `CARGO_PKG_VERSION`. The executable does not read a manifest
or runtime version setting. CI can assign a release version before compilation;
automated assignment and version handshakes are not implemented.

**Implemented components versus running service.** Storage can persist established
configuration and checkpoints, while the stream initializer recovers one stream,
cleans later pairs, publishes recovered progress and returns an active pair. Its
result can become an indexed writer without I/O. These APIs are usable independently
of the executable scaffold. Durability scheduling, live rotation, historical
queries, client admission, networking and replication still require application
integration.

</details>

## Performance

No service, durable-storage or recovery throughput has been measured. The
[record benchmarks](https://github.com/FastFinTech/transaction_log/blob/main/services/transaction-log-exports/benches/README.md)
exercise reusable record I/O over loopback, not this service lifecycle.

## Validation

```sh
cargo test -p transaction-log --locked
cargo test -p transaction-log --release --locked
cargo clippy -p transaction-log --all-targets --locked -- -D warnings
cargo fmt --all --check
cargo rustdoc -p transaction-log --bin transaction-log --locked -- -D warnings
```

The [streams documentation-test guidance](https://github.com/FastFinTech/transaction_log/blob/main/services/transaction-log/src/streams/README.md#verification-and-performance)
explains checking examples because Cargo skips doctests for this binary target.
