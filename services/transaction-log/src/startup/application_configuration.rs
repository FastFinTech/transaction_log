use anyhow::Result;
use conf::Conf;
use getset::Getters;

use crate::clustering::configuration::ClusteringConfiguration;
use crate::raw_configuration::RawApplicationConfiguration;
use crate::storage::StorageConfig;

/// Validated application settings for the current invocation.
#[derive(Debug, Getters)]
#[getset(get = "pub")]
pub struct ApplicationConfiguration {
    /// Storage settings with an absolute root.
    storage: StorageConfig,
    /// The deployment mode and, in cluster mode, the node slot and domain.
    clustering: ClusteringConfiguration,
}

/// Loads process arguments and environment variables and validates the settings.
///
/// The argument parser handles help and input diagnostics. This step resolves
/// the storage path without opening the configured root.
///
/// # Errors
///
/// Returns the typed clustering error or the storage path resolution error.
pub fn load_configuration() -> Result<ApplicationConfiguration> {
    let (storage_directory, clustering) = RawApplicationConfiguration::parse().into_parts();
    let clustering = ClusteringConfiguration::try_from(clustering)?;
    let storage = StorageConfig::new(storage_directory)?;
    Ok(ApplicationConfiguration {
        storage,
        clustering,
    })
}
