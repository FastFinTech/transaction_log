# Clustering

The HTTP router reports a node's established UUID for a fixed-membership cluster.
Peer handshakes, replication and readiness are planned.

## Types and modules

| Item | Responsibility |
| --- | --- |
| [`cluster_routes()`] | Build the HTTP router with an established cluster UUID. |
| [`ClusterClient`] | Own the shared HTTP transport and the configured master's URL. |
| [`MasterClient`] | Expose master-specific operations through a borrowed cluster client. |
| [`models`] | Define the Serde request and response types shared by the HTTP client and handlers. |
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

### Cluster client

`ClusterClient::new` takes the validated membership. Its `master()` method
returns a [`MasterClient`] that borrows the cluster client. `MasterClient::get_cluster_id()`
sends a direct `GET /cluster/id` request to the derived master hostname on port
`8081`, with a 10-second timeout. It requires HTTP 200 and a JSON body of at most
4 KiB that decodes as `GetClusterIdResponse`. Redirect status codes fail the lookup.
Deployment DNS and routing determine which node supplies the UUID. Peer
authentication and version negotiation remain planned.

<details>
<summary>Design and maintenance notes</summary>

The shared Serde model defines the JSON shape for the handler and client.
`ClusterClient` owns the JSON GET helper. It checks the HTTP status and applies
the body limit with `axum::body::to_bytes` before deserializing the response.
`MasterClient` supplies the target and response model, then extracts the UUID.
Future replica operations can reuse this transport through their own
role-specific views.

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
invalid or oversized response bodies. Configuration and storage tests cover
parsed options, validated cluster values and persisted metadata.
