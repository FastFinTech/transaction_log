//! Wire models shared by the cluster HTTP client and routes.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Established UUID returned by the cluster ID endpoint.
#[derive(Deserialize, Serialize)]
pub(super) struct GetClusterIdResponse {
    cluster_id: Uuid,
}

impl GetClusterIdResponse {
    pub(super) fn new(cluster_id: Uuid) -> Self {
        Self { cluster_id }
    }

    pub(super) fn cluster_id(&self) -> Uuid {
        self.cluster_id
    }
}
