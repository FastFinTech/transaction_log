use getset::Getters;

use super::{ClusteringConfiguration, StorageConfiguration};

/// Application settings assembled from validated subsystem configurations.
#[derive(Debug, Getters)]
#[getset(get = "pub")]
pub struct ApplicationConfiguration {
    /// Validated storage settings for this node.
    storage: StorageConfiguration,
    /// Established clustering settings for this deployment.
    clustering: ClusteringConfiguration,
}

impl ApplicationConfiguration {
    /// Combines already validated storage and established clustering settings.
    pub fn new(storage: StorageConfiguration, clustering: ClusteringConfiguration) -> Self {
        Self {
            storage,
            clustering,
        }
    }
}
