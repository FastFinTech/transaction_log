# Clustering

The HTTP router reports a node's established UUID for a fixed-membership cluster.
Replica UUID lookup, handshakes, replication and readiness are planned.

## Types and modules

| Item | Responsibility |
| --- | --- |
| [`cluster_routes()`] | Build the HTTP router with an established cluster UUID. |
| [`Options`](crate::configuration::Options) | Operator inputs for startup. |
| [`ClusteringConfiguration`](crate::configuration::ClusteringConfiguration) | Established deployment settings and the supplied UUID. |
| [`StorageProvider`](crate::storage::StorageProvider) | Read and publish established deployment settings and checkpoints. |

[cluster design](https://github.com/FastFinTech/transaction_log/blob/main/CLUSTERING.md)
records the agreed lifecycle and open questions. The master assigns and saves
the cluster UUID during [startup](crate::startup). Replica UUID lookup and
coordinated operating sessions remain planned.

## Behavior and guarantees

The planned runtime uses one permanent master and exactly two required replicas.
A session requires all three configured members.

### Cluster ID route

[`cluster_routes()`] builds an Axum router for an established master or replica.
`GET /cluster/id` returns HTTP 200 and the established UUID as canonical
hyphenated text with `Content-Type: text/plain; charset=utf-8`. The route path
allows a fresh replica to address the master before learning its UUID. Startup
serves the route after establishing or validating the node's configuration.
See [startup behavior](crate::startup#behavior-and-guarantees).

<details>
<summary>Design and maintenance notes</summary>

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

Configuration and storage tests cover parsed options, validated cluster values
and persisted metadata. Replica startup exchange and coordinated session behavior
remain planned.
