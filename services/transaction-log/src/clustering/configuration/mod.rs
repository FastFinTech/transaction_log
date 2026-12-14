#![doc = include_str!("README.md")]
#![deny(missing_docs)]

mod cluster_membership;
mod clustering_configuration;
mod established_clustering_configuration;
mod hostname;
mod node_name;

pub use cluster_membership::ClusterMembership;
pub use clustering_configuration::{ClusteringConfiguration, ClusteringConfigurationError};
pub use established_clustering_configuration::EstablishedClusteringConfiguration;
pub use hostname::{Hostname, HostnameError, HostnameErrorKind};
pub use node_name::NodeName;
