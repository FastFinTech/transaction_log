use std::sync::Arc;

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use transaction_log_exports::StreamId;
use uuid::Uuid;

use crate::storage::StorageProvider;

use super::{
    CLUSTER_ID_PATH, STREAM_CHECKPOINTS_PATH,
    models::{GetClusterIdResponse, GetStreamCheckpointsRequest, GetStreamCheckpointsResponse},
};

#[derive(Clone)]
struct ClusterRouteState {
    cluster_id: Uuid,
    storage: Arc<StorageProvider>,
}

/// Registers the cluster identity and recovered checkpoint routes for this node.
///
/// The caller completes local stream recovery before serving this router.
pub fn cluster_routes(cluster_id: Uuid, storage: Arc<StorageProvider>) -> Router {
    Router::new()
        .route(CLUSTER_ID_PATH, get(get_cluster_id))
        .route(STREAM_CHECKPOINTS_PATH, get(get_stream_checkpoints))
        .with_state(ClusterRouteState {
            cluster_id,
            storage,
        })
}

async fn get_cluster_id(State(state): State<ClusterRouteState>) -> Json<GetClusterIdResponse> {
    Json(GetClusterIdResponse::new(state.cluster_id))
}

async fn get_stream_checkpoints(
    State(state): State<ClusterRouteState>,
    Path(request): Path<GetStreamCheckpointsRequest>,
) -> Result<Json<GetStreamCheckpointsResponse>, StatusCode> {
    if request.cluster_id() != state.cluster_id {
        return Err(StatusCode::NOT_FOUND);
    }

    read_checkpoint_snapshot(&state.storage)
        .await
        .map(Json)
        .map_err(|error| {
            eprintln!("reading recovered stream checkpoints failed: {error:#}");
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

async fn read_checkpoint_snapshot(
    storage: &StorageProvider,
) -> Result<GetStreamCheckpointsResponse> {
    let mut checkpoints = Vec::new();
    for stream_id in StreamId::all() {
        let Some(checkpoint) = storage.read_checkpoint(stream_id).await? else {
            continue;
        };
        let checkpoint_stream = checkpoint.end().record_id().stream_id();
        ensure!(
            checkpoint_stream == stream_id,
            "checkpoint for stream {stream_id} identifies stream {checkpoint_stream}",
        );
        checkpoints.push(checkpoint);
    }
    Ok(GetStreamCheckpointsResponse::new(checkpoints)?)
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use axum::http::header::CONTENT_TYPE;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use crate::storage::test_support::storage_configuration;

    use super::*;

    #[tokio::test]
    async fn serves_recovered_checkpoints_for_the_local_cluster() {
        let root = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            StorageProvider::new(storage_configuration(root.path()))
                .await
                .unwrap(),
        );
        let cluster_id = Uuid::parse_str("12345678-9abc-def0-1234-56789abcdef0").unwrap();
        let first =
            json!({"end": {"record_id": {"stream_id": 7, "sequence_number": 0}, "position": 16}});
        let last = json!({"end": {"record_id": {"stream_id": 4095, "sequence_number": 9}, "position": 160}});
        for (stream_id, checkpoint) in [(StreamId::MAX, &last), (StreamId::new(7).unwrap(), &first)]
        {
            tokio::fs::write(
                storage.checkpoint_file_path(stream_id),
                checkpoint.to_string(),
            )
            .await
            .unwrap();
        }

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = cluster_routes(cluster_id, Arc::clone(&storage));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let response = client
            .get(format!("http://{address}/cluster/id"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        let payload: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert_eq!(payload, json!({"cluster_id": cluster_id}));

        let snapshot_url = format!("http://{address}/cluster/{cluster_id}/checkpoints");
        let response = client.get(&snapshot_url).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        let payload: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert_eq!(payload, json!({"checkpoints": [first, last]}));

        tokio::fs::write(storage.checkpoint_file_path(StreamId::MIN), "{")
            .await
            .unwrap();
        let other_cluster = Uuid::nil();
        let response = client
            .get(format!(
                "http://{address}/cluster/{other_cluster}/checkpoints"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let response = client.get(&snapshot_url).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        server.abort();
        let _ = server.await;
    }
}
