use axum::{Router, extract::State, routing::get};
use uuid::Uuid;

/// Registers the cluster identity route with this node's established UUID.
///
/// `GET /cluster/id` returns the UUID as hyphenated plain text.
pub fn cluster_routes(cluster_id: Uuid) -> Router {
    Router::new()
        .route("/cluster/id", get(get_cluster_id))
        .with_state(cluster_id)
}

async fn get_cluster_id(State(cluster_id): State<Uuid>) -> String {
    cluster_id.to_string()
}
