use std::path::PathBuf;

use conf::Conf;
use getset::Getters;

/// Service startup options grouped by subsystem.
#[derive(Debug, Getters, Conf)]
#[getset(get = "pub")]
#[conf(serde)]
pub struct Options {
    /// Storage inputs for this node.
    #[conf(flatten, serde(flatten))]
    storage: StorageOptions,
    /// Deployment mode and optional cluster settings.
    #[conf(flatten, serde(flatten))]
    clustering: ClusteringOptions,
}

/// Storage options for this node.
#[derive(Debug, Getters, Conf)]
#[getset(get = "pub")]
#[conf(serde)]
pub struct StorageOptions {
    /// Storage directory as supplied, before path resolution or inspection.
    #[conf(long = "storage-directory", env = "TL_STORAGE_DIRECTORY")]
    #[cfg_attr(windows, conf(default_value = "./data"))]
    #[cfg_attr(not(windows), conf(default_value = "/data"))]
    storage_directory: PathBuf,
}

/// Deployment options awaiting validation by the clustering subsystem.
#[derive(Debug, Clone, PartialEq, Eq, Getters, Conf)]
#[getset(get = "pub")]
#[conf(serde)]
pub struct ClusteringOptions {
    /// Deployment mode (`single` or `cluster`), permanent on initialized storage.
    #[conf(long = "cluster-mode", env = "TL_CLUSTER_MODE")]
    mode: String,
    /// Optional cluster settings. Supplying either field requires both.
    #[conf(flatten)]
    cluster: Option<ClusterOptions>,
}

/// Complete cluster options awaiting validation by the clustering subsystem.
#[derive(Debug, Clone, PartialEq, Eq, Getters, Conf)]
#[getset(get = "pub")]
#[conf(serde)]
pub struct ClusterOptions {
    /// Local node name: master, replica-1 or replica-2. Required in cluster mode.
    /// Permanent once initialized; cannot change for this node's storage.
    #[conf(long = "cluster-my-node-name", env = "TL_CLUSTER_MY_NODE_NAME")]
    my_node_name: String,
    /// Cluster DNS domain; node addresses are node-name.domain. Required in cluster mode.
    #[conf(long = "cluster-domain", env = "TL_CLUSTER_DOMAIN")]
    cluster_domain: String,
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn loads_flat_storage_and_cluster_fields_from_multiple_sources() {
        let options = Options::conf_builder()
            .args(["transaction-log", "--cluster-mode", "cluster"])
            .env([("TL_CLUSTER_MY_NODE_NAME", "replica-2")])
            .doc(
                "app.json",
                serde_json::json!({
                    "storage_directory": "node-data",
                    "mode": "single",
                    "cluster": {"cluster_domain": "db.example"},
                }),
            )
            .try_parse()
            .unwrap();

        assert_eq!(
            options.storage().storage_directory().as_path(),
            Path::new("node-data")
        );
        assert_eq!(options.clustering().mode(), "cluster");
        let cluster = options.clustering().cluster().as_ref().unwrap();
        assert_eq!(cluster.my_node_name(), "replica-2");
        assert_eq!(cluster.cluster_domain(), "db.example");
    }
}
