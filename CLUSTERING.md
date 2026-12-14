# Clustering and read replicas

This document records the agreed initial deployment and recovery design.
The [configuration module](services/transaction-log/src/configuration/README.md)
defines operator options and validated clustering settings. Startup serves the
cluster UUID endpoint and initializes fresh replicas from the master. The
executable prints its version and exits. Executable integration, authenticated
cluster enrollment, replication and command-handler connections remain planned.
The [main README](README.md) tracks overall progress.

## Permanent mode and fixed membership

A database is initialized as either single or cluster. Its persisted mode is
permanent. Startup checks `--cluster-mode` against the saved metadata and rejects
a mismatch. The lifecycle caller enforces permanent identity and write-once
establishment through the [storage metadata API](services/transaction-log/src/storage/README.md#clustering-configuration-persistence).
Cluster enrollment and complete cross-platform durable publication remain to be
specified.

Each cluster has exactly one permanent master and two permanent replicas:
`master`, `replica-1`, `replica-2`. There is no replica count setting, arbitrary
member list, live enrollment, election, promotion or automatic master failover.
The local node name (`--cluster-my-node-name`) is permanent for initialized storage.
Startup rejects a configured slot that differs from persisted local configuration.
If the master fails, commands remain unavailable until the same logical master
recovers. Deployment may replace its process while preserving storage and identity.

`ClusteringConfiguration` carries the permanent UUID and deployment settings in
either mode. Startup preserves the saved UUID and generates one for fresh
standalone or master storage. The master assigns the authoritative cluster UUID
and saves it with its local settings. Each fresh replica obtains that UUID
from the master over HTTP and saves it with its own settings. The configured
domain supplies the routing namespace. Changing the
domain requires coordinated validation, which remains planned.
Persisted member/storage identities must prevent replacement or empty storage from
silently substituting for an initialized member. Exactly two processes claiming
replica slots do not prove a safe recovery. Enrollment, storage
identities and durable-history reconciliation remain to be specified.

## Minimal configuration and derived DNS

Single mode needs only `TL_CLUSTER_MODE=single`. A cluster member supplies:

```text
TL_CLUSTER_MODE=cluster
TL_CLUSTER_MY_NODE_NAME=replica-1
TL_CLUSTER_DOMAIN=payments.example.com
```

The application derives `master.payments.example.com`,
`replica-1.payments.example.com` and `replica-2.payments.example.com`.
Deployment owns DNS/routing those names to the intended instances. No individual
hostname mappings are configured. All machines use the same domain and differ
only in their explicit local node slot. Domain case/whitespace normalize; an
optional trailing root dot is retained. Derived names must fit hostname limits.
The configuration specifications own parsing and error contracts.

Replicas initiate clustering connections to the master. Cluster, command-handler
and read traffic use fixed separate ports. Startup serves the cluster ID route
on port `8081` for any clustered node with an established identity. A fresh
replica uses this port to request its UUID from the derived master hostname.
Command-handler and read port assignments remain open. See the
[cluster ID route](services/transaction-log/src/clustering/README.md#cluster-id-route).

The initial UUID lookup relies on deployment DNS and routing to select the
master. Runtime handshakes must verify expected peer slots and reject duplicate
active slots. Peer authentication and storage identity checks remain planned.
Shared agreement compares validated cluster domains, excluding local slots.
Membership stores only the local slot and domain. The three node hostnames are
derived when needed.

Local debugging can use three containers with network aliases, or separate native
processes with local address mappings and listeners bound to distinct addresses.
Each node needs separate storage. Development networking and debugger timeout
behavior are not yet implemented. In Kubernetes, peer names must be available
before application readiness to avoid a startup DNS/readiness cycle; address
publication and pod startup ordering belong to deployment design.

## Coordinated operating sessions

Each node can save its local configuration as soon as it has the cluster UUID.
A failed first UUID lookup leaves the replica unassigned. Storage provider
construction may initialize stream directories before startup loads the saved
settings. See the [startup configuration step](services/transaction-log/src/startup/README.md).

After confirming local settings, each node recovers its local streams before
opening the cluster listener. See
[local stream recovery](services/transaction-log/src/startup/README.md#local-stream-recovery).

Accept clustering connections and reconcile durable histories before admitting
command handlers. Readiness requires all three fixed members to be connected
and their histories reconciled.
Recovery must preserve saved data even if the master lacks records retained by
replicas; a restart cannot simply declare the master's log authoritative. The
transaction log is the writer application's source of truth. After a service
crash, the writer restarts and reloads from the transaction log, resynchronizing
to all data saved there. Only the small tail not saved before the crash may
be lost.

Once serving, membership is frozen. Losing either replica ends the cluster session:
the master stops command admission, invalidates handler connections and exits.
There is no degraded operation, runtime rejoin or replacement connection. Master
failure also ends command service. Restart/resynchronization is a coordinated
cluster operation, cascading to command-handler restart/reconnection. Replicas must
not continue exposing a stale session as ready. A master process restart alone is
not proof that all members have entered a fresh, reconciled session.

Deployment restarts failed processes, and every new session passes the full startup
gate. This intentionally favors a simpler consistent recovery boundary over
continuous availability and avoids potentially terabyte-scale catch-up during
normal operation. Failure detection, timeouts, coordination, shutdown sequencing
and readiness publication remain unspecified. No runtime enforcement exists yet.

The service does not acknowledge individual writes. Its planned writer protocol
reports advancing checkpoints once per second for each stream the connected writer
has locked for write access. On a transaction-log error, the process crashes and
attempts best-possible recovery; the writer disconnects, restarts and reloads from
the log. This means there is no per-command acknowledgement outcome to resolve,
but the exact checkpoint durability boundary and handling of the unsaved tail
still need an explicit contract. Restarting processes alone does not supply
those guarantees.

Reliable operation for months and 99.99% availability are targets, not established
results. Full-session recovery duration and interruption frequency must be measured;
there are no cluster performance measurements or availability guarantees yet.

## Message transport

The [message I/O crate](lib/message-io/README.md) implements async
`read_message::<T>()` and `write_message(&value)` for Tokio byte sources/destinations
and Serde types. A four-byte little-endian body length precedes one Postcard value,
bounded to 1 MiB. The crate owns framing, EOF, completion and cancellation contracts
and is intended for intermittent non-hot-path use.

Application-version agreement precedes the clustering handshake. Application
schemas, cluster/session identity checks and connection integration remain planned;
generic message I/O adds no type identifier or version negotiation. Bulk record
replication has not been assigned this encoding.

## Kubernetes deployment responsibility

Exclusive execution of the logical master is required. The intended deployment
uses a StatefulSet with one master pod and a persistent volume using
`ReadWriteOncePod` with a supported CSI driver. StatefulSets provide at-most-one
semantics for a pod identity; `ReadWriteOncePod` constrains access to one pod.
Ordinary `ReadWriteOnce` constrains access to one node and can allow several pods
on that node to access the same volume.

Forced replacement requires confirming that the old master stopped. Force-deleting
a StatefulSet pod can violate at-most-one semantics if the old process is running.
The design relies on deployment enforcement, without master election or distributed
locking. Kubernetes manifests and operational procedures are not implemented.

References: [StatefulSet force deletion](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/)
and [volume access modes](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes).

## Open durability and read contracts

- Whether a reported checkpoint guarantees flush, durable synchronization, or another
  persistence boundary.
- Exact recovery behavior and the maximum unsaved tail that can be lost on a crash.
- Startup recovery, commitment evidence and reconciliation of divergent histories.
- Failure detection and whether lag/persistence errors end a session.
- Writer reload/resynchronization protocol and duplicate prevention during replay.
- Read freshness and admission during startup or after session loss.
- Safe replacement of failed storage without discarding acknowledged data.

These require further design before runtime implementation.
