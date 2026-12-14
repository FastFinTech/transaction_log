#![doc = include_str!("README.md")]
#![deny(missing_docs)]

mod app_configuration;
mod clustering_configuration;
mod options;
mod storage_configuration;

pub use app_configuration::ApplicationConfiguration;
pub use clustering_configuration::{
    ClusterMembership, ClusteringConfiguration, ClusteringMode, ClusteringModeError, Hostname,
    HostnameError, HostnameErrorKind, NodeName, NodeNameError,
};
pub use options::{ClusterOptions, ClusteringOptions, Options, StorageOptions};
pub use storage_configuration::StorageConfiguration;
