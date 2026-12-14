#![doc = include_str!("README.md")]
#![deny(missing_docs)]

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use conf::Conf;
use tokio::{net::TcpListener, task::JoinSet};
use transaction_log_exports::StreamId;
use uuid::Uuid;

use crate::{
    clustering::{CLUSTER_PORT, ClusterClient, cluster_routes},
    configuration::{
        ClusterMembership, ClusteringConfiguration, ClusteringMode, ClusteringOptions, Hostname,
        NodeName, Options, StorageConfiguration,
    },
    storage::StorageProvider,
    streams::{InitializedStream, StreamInitializer},
};

const CLUSTER_LISTEN_ADDR: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), CLUSTER_PORT);

/// Confirms the local settings and runs the startup path for the deployment mode.
///
/// Directory initialization completes before the metadata read. With no saved
/// settings, a standalone node or master generates a UUID. A replica obtains its
/// UUID from the master. Startup then saves the UUID with the local settings.
/// The caller must arrange exclusive access to the storage root. Startup
/// recovers local streams in every mode and returns them in stream ID order.
/// Clustered startup then runs the cluster HTTP server and retains the streams
/// while the server runs.
///
/// # Errors
///
/// Returns errors from parsing options, validating configuration, accessing
/// storage, recovering streams, fetching the master's UUID, or starting the
/// server. Changes to the saved cluster domain still require coordination.
pub async fn startup() -> Result<Vec<InitializedStream>> {
    let (storage, configuration) = confirm_clustering_configuration(Options::try_parse()?).await?;
    let storage = Arc::new(storage);
    let streams = recover_streams(&storage).await?;

    if matches!(configuration.mode(), ClusteringMode::Cluster(_)) {
        let listener = TcpListener::bind(CLUSTER_LISTEN_ADDR)
            .await
            .with_context(|| format!("binding the cluster listener at {CLUSTER_LISTEN_ADDR}"))?;
        axum::serve(
            listener,
            cluster_routes(*configuration.cluster_id(), storage),
        )
        .await?;
    }
    Ok(streams)
}

async fn confirm_clustering_configuration(
    options: Options,
) -> Result<(StorageProvider, ClusteringConfiguration)> {
    let storage_configuration = StorageConfiguration::try_from(options.storage())?;
    let storage = StorageProvider::new(storage_configuration).await?;
    let saved = storage.read_clustering_configuration().await?;
    let requested = parse_clustering_mode(options.clustering())?;

    let configuration = match saved {
        Some(saved) => {
            validate_saved_settings(saved.mode(), &requested)?;
            saved
        }
        None => {
            let established = establish_clustering(requested).await?;
            storage.write_clustering_configuration(&established).await?;
            established
        }
    };
    Ok((storage, configuration))
}

async fn recover_streams(storage: &Arc<StorageProvider>) -> Result<Vec<InitializedStream>> {
    let mut tasks = JoinSet::new();
    for stream_id in StreamId::all() {
        let storage = Arc::clone(storage);
        tasks.spawn(async move {
            StreamInitializer::initialize(stream_id, &storage)
                .await
                .with_context(|| format!("recovering stream {stream_id}"))
        });
    }

    let mut results = Vec::with_capacity(StreamId::COUNT);
    while let Some(result) = tasks.join_next().await {
        results.push(result.context("joining a stream recovery task").flatten());
    }

    let mut streams = results.into_iter().collect::<Result<Vec<_>>>()?;
    streams.sort_unstable_by_key(|stream| stream.file_id().stream_id());
    Ok(streams)
}

fn parse_clustering_mode(options: &ClusteringOptions) -> Result<ClusteringMode> {
    let mode = options.mode();
    match (mode.trim(), options.cluster()) {
        ("single", None) => Ok(ClusteringMode::Single),
        ("single", Some(_)) => bail!("single mode must not specify a cluster node name or domain"),
        ("cluster", None) => bail!("cluster mode requires a cluster node name and domain"),
        ("cluster", Some(cluster)) => {
            let node = NodeName::parse(cluster.my_node_name().clone())?;
            let domain = Hostname::parse(cluster.cluster_domain().clone())?;
            Ok(ClusteringMode::Cluster(ClusterMembership::new(
                node, domain,
            )))
        }
        _ => bail!("invalid clustering mode {mode:?}. Expected single or cluster"),
    }
}

fn validate_saved_settings(saved: &ClusteringMode, requested: &ClusteringMode) -> Result<()> {
    if saved == requested {
        return Ok(());
    }

    let (ClusteringMode::Cluster(saved), ClusteringMode::Cluster(requested)) = (saved, requested)
    else {
        bail!("configured deployment mode differs from saved mode");
    };
    ensure!(
        saved.my_node_name() == requested.my_node_name(),
        "configured node slot {} differs from saved slot {}",
        requested.my_node_name().name(),
        saved.my_node_name().name(),
    );
    // TODO: Validate a configured domain change with all members before saving it.
    bail!("changing the saved cluster domain requires coordination with all members");
}

async fn establish_clustering(mode: ClusteringMode) -> Result<ClusteringConfiguration> {
    let cluster_id = match &mode {
        ClusteringMode::Cluster(membership) if !membership.is_master() => {
            ClusterClient::new(membership)?
                .master()
                .get_cluster_id()
                .await?
        }
        ClusteringMode::Single | ClusteringMode::Cluster(_) => Uuid::new_v4(),
    };
    Ok(ClusteringConfiguration::new(cluster_id, mode))
}

#[cfg(test)]
mod tests {
    use std::{ffi::OsStr, path::Path};

    use super::*;
    use crate::configuration::{HostnameError, HostnameErrorKind, NodeNameError};

    fn options(root: &Path, env: &[(&str, &str)]) -> Options {
        Options::try_parse_from(
            [
                OsStr::new("transaction-log"),
                OsStr::new("--storage-directory"),
                root.as_os_str(),
            ],
            env.iter().copied(),
        )
        .unwrap()
    }

    fn mode_from_options(mode: &str, membership: Option<(&str, &str)>) -> Result<ClusteringMode> {
        let mut env = vec![("TL_CLUSTER_MODE", mode)];
        if let Some((node, domain)) = membership {
            env.extend([
                ("TL_CLUSTER_MY_NODE_NAME", node),
                ("TL_CLUSTER_DOMAIN", domain),
            ]);
        }
        parse_clustering_mode(options(Path::new("."), &env).clustering())
    }

    #[test]
    fn parses_single_and_normalizes_cluster_options() {
        assert_eq!(
            mode_from_options(" single ", None).unwrap(),
            ClusteringMode::Single,
        );
        let ClusteringMode::Cluster(membership) =
            mode_from_options(" cluster ", Some((" replica-2 ", " CLUSTER.EXAMPLE. "))).unwrap()
        else {
            panic!("expected cluster membership");
        };
        assert_eq!(membership.my_node_name(), &NodeName::Replica2);
        assert_eq!(membership.cluster_domain().name(), "cluster.example.");
    }

    #[test]
    fn rejects_invalid_modes_and_inconsistent_cluster_options() {
        for (mode, membership, expected) in [
            (" Single ", None, "invalid clustering mode \" Single \""),
            ("cluster", None, "cluster mode requires"),
            (
                "single",
                Some(("master", "cluster.example")),
                "single mode must not specify",
            ),
        ] {
            let error = mode_from_options(mode, membership).unwrap_err();
            assert!(error.to_string().contains(expected));
        }
    }

    #[test]
    fn preserves_cluster_node_name_and_hostname_errors() {
        let error = mode_from_options("cluster", Some((" replica-3 ", "cluster.example")))
            .unwrap_err()
            .downcast::<NodeNameError>()
            .unwrap();
        assert_eq!(error.value(), " replica-3 ");

        let error = mode_from_options("cluster", Some(("master", " bad_name ")))
            .unwrap_err()
            .downcast::<HostnameError>()
            .unwrap();
        assert_eq!(error.name(), " bad_name ");
        assert_eq!(
            error.kind(),
            HostnameErrorKind::InvalidCharacter { byte_index: 3 },
        );
    }

    #[tokio::test]
    async fn fresh_single_publishes_a_uuid_and_restart_retains_it() {
        let root = tempfile::tempdir().unwrap();
        let metadata = root.path().join("clustering.json");
        let env = [("TL_CLUSTER_MODE", "single")];

        confirm_clustering_configuration(options(root.path(), &env))
            .await
            .unwrap();
        let published = tokio::fs::read(&metadata).await.unwrap();
        let configuration: ClusteringConfiguration = serde_json::from_slice(&published).unwrap();
        assert_eq!(configuration.mode(), &ClusteringMode::Single);
        assert_eq!(configuration.cluster_id().get_version_num(), 4);

        confirm_clustering_configuration(options(root.path(), &env))
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&metadata).await.unwrap(), published);
    }

    #[tokio::test]
    async fn established_cluster_checks_settings_without_rewriting_metadata() {
        let root = tempfile::tempdir().unwrap();
        let metadata = root.path().join("clustering.json");
        let published = br#"{
  "cluster_id": "12345678-9abc-def0-1234-56789abcdef0",
  "clustering_configuration": {"cluster": {
    "my_node_name": "replica-1", "cluster_domain": "db.example"
  }}
}"#;
        tokio::fs::write(&metadata, published).await.unwrap();

        let single = options(root.path(), &[("TL_CLUSTER_MODE", "single")]);
        let error = confirm_clustering_configuration(single).await.unwrap_err();
        assert!(error.to_string().contains("differs from saved mode"));

        for (node, domain, expected_error) in [
            ("replica-2", "db.example", Some("differs from saved slot")),
            ("replica-1", "other.example", Some("requires coordination")),
            (" replica-1 ", " DB.EXAMPLE ", None),
        ] {
            let result = confirm_clustering_configuration(options(
                root.path(),
                &[
                    ("TL_CLUSTER_MODE", "cluster"),
                    ("TL_CLUSTER_MY_NODE_NAME", node),
                    ("TL_CLUSTER_DOMAIN", domain),
                ],
            ))
            .await;
            if let Some(expected_error) = expected_error {
                assert!(result.unwrap_err().to_string().contains(expected_error));
            } else {
                result.unwrap();
            }
        }
        assert_eq!(tokio::fs::read(&metadata).await.unwrap(), published);
    }

    #[tokio::test]
    async fn fresh_master_publishes_a_uuid_and_restart_retains_it() {
        let root = tempfile::tempdir().unwrap();
        let metadata = root.path().join("clustering.json");
        let env = [
            ("TL_CLUSTER_MODE", "cluster"),
            ("TL_CLUSTER_MY_NODE_NAME", "master"),
            ("TL_CLUSTER_DOMAIN", " DB.EXAMPLE. "),
        ];

        confirm_clustering_configuration(options(root.path(), &env))
            .await
            .unwrap();
        let published = tokio::fs::read(&metadata).await.unwrap();
        let configuration: ClusteringConfiguration = serde_json::from_slice(&published).unwrap();
        let ClusteringMode::Cluster(membership) = configuration.mode() else {
            panic!("expected cluster membership");
        };
        assert_eq!(membership.my_node_name(), &NodeName::Master);
        assert_eq!(membership.cluster_domain().name(), "db.example.");
        assert_eq!(configuration.cluster_id().get_version_num(), 4);

        confirm_clustering_configuration(options(root.path(), &env))
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&metadata).await.unwrap(), published);
    }
}
