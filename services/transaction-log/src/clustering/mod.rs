#![doc = include_str!("README.md")]
#![deny(missing_docs)]

mod cluster_client;
mod cluster_routes;
pub mod models;

pub use cluster_client::{ClusterClient, MasterClient, ReplicaClient};
pub use cluster_routes::cluster_routes;

pub(crate) const CLUSTER_PORT: u16 = 8081;
const CLUSTER_ID_PATH: &str = "/cluster/id";
const STREAM_CHECKPOINTS_PATH: &str = "/cluster/{cluster_id}/checkpoints";
