#![doc = include_str!("README.md")]
#![deny(missing_docs)]

use anyhow::{Result, bail, ensure};
use conf::Conf;
use uuid::Uuid;

use crate::{
    configuration::{
        ClusteringConfiguration, ClusteringMode, NodeName, Options, StorageConfiguration,
    },
    storage::StorageProvider,
};

/// Loads process options and establishes or checks the local clustering settings.
///
/// Directory initialization completes before the metadata read. A standalone
/// deployment with no saved settings gets a new UUID and a configuration file.
/// The caller must arrange exclusive access to the storage root.
///
/// # Errors
///
/// Returns errors from parsing options, validating configuration, or accessing
/// storage. First-time clustered startup and changes to the saved cluster domain
/// require coordination that is still pending.
pub async fn startup() -> Result<()> {
    startup_with_options(Options::try_parse()?).await
}

async fn startup_with_options(options: Options) -> Result<()> {
    let storage_configuration = StorageConfiguration::try_from(options.storage())?;
    let storage = StorageProvider::new(storage_configuration).await?;
    let saved_clustering_configuration = storage.read_clustering_configuration().await?;
    let configured_mode = ClusteringMode::try_from(options.clustering())?;

    if let Some(saved_clustering_configuration) = saved_clustering_configuration {
        match (saved_clustering_configuration.mode(), &configured_mode) {
            (ClusteringMode::Single, ClusteringMode::Single) => {}
            (ClusteringMode::Cluster(saved), ClusteringMode::Cluster(configured)) => {
                ensure!(
                    saved.my_node_name() == configured.my_node_name(),
                    "configured node slot {} differs from saved slot {}",
                    configured.my_node_name().name(),
                    saved.my_node_name().name(),
                );
                // TODO: Validate a configured domain change with all members before saving it.
                ensure!(
                    saved.cluster_domain() == configured.cluster_domain(),
                    "changing the saved cluster domain requires coordination with all members",
                );
            }
            _ => bail!("configured deployment mode differs from saved mode"),
        }
    } else {
        let cluster_id = match &configured_mode {
            ClusteringMode::Cluster(membership) if !membership.is_master() => {
                get_cluster_id_from_master_node(&membership.hostname(NodeName::Master)).await?
            }
            ClusteringMode::Single | ClusteringMode::Cluster(_) => Uuid::new_v4(),
        };
        let configuration = ClusteringConfiguration::new(cluster_id, configured_mode);

        // TODO: Agree on the UUID, shared domain and expected slots with all fixed members.
        ensure!(
            matches!(configuration.mode(), ClusteringMode::Single),
            "first clustered startup requires agreement from all members",
        );
        storage
            .write_clustering_configuration(&configuration)
            .await?;
    }

    Ok(())
}

async fn get_cluster_id_from_master_node(master_hostname: &str) -> Result<Uuid> {
    // TODO: Connect to the master and obtain the cluster UUID during establishment.
    bail!("fetching the cluster UUID from {master_hostname} is not implemented")
}

#[cfg(test)]
mod tests {
    use std::{ffi::OsStr, path::Path};

    use super::*;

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

    #[tokio::test]
    async fn fresh_single_publishes_a_uuid_and_restart_retains_it() {
        let root = tempfile::tempdir().unwrap();
        let metadata = root.path().join("clustering.json");
        let env = [("TL_CLUSTER_MODE", "single")];

        startup_with_options(options(root.path(), &env))
            .await
            .unwrap();
        let published = tokio::fs::read(&metadata).await.unwrap();
        let configuration: ClusteringConfiguration = serde_json::from_slice(&published).unwrap();
        assert_eq!(configuration.mode(), &ClusteringMode::Single);
        assert_eq!(configuration.cluster_id().get_version_num(), 4);

        startup_with_options(options(root.path(), &env))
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
        let error = startup_with_options(single).await.unwrap_err();
        assert!(error.to_string().contains("differs from saved mode"));

        for (node, domain, expected_error) in [
            ("replica-2", "db.example", Some("differs from saved slot")),
            ("replica-1", "other.example", Some("requires coordination")),
            (" replica-1 ", " DB.EXAMPLE ", None),
        ] {
            let result = startup_with_options(options(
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
    async fn fresh_cluster_leaves_metadata_unassigned_while_coordination_is_pending() {
        let root = tempfile::tempdir().unwrap();
        for (node, expected_error) in [
            ("master", "requires agreement from all members"),
            (
                "replica-2",
                "fetching the cluster UUID from master.db.example.",
            ),
        ] {
            let error = startup_with_options(options(
                root.path(),
                &[
                    ("TL_CLUSTER_MODE", "cluster"),
                    ("TL_CLUSTER_MY_NODE_NAME", node),
                    ("TL_CLUSTER_DOMAIN", " DB.EXAMPLE. "),
                ],
            ))
            .await
            .unwrap_err();
            assert!(error.to_string().contains(expected_error));
            assert!(!root.path().join("clustering.json").exists());
            assert!(!root.path().join("clustering.json.pending").exists());
        }
    }
}
