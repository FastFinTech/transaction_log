use axum::{Json, Router, extract::State, routing::get};
use uuid::Uuid;

use super::{CLUSTER_ID_PATH, models::GetClusterIdResponse};

/// Registers the cluster identity route with this node's established UUID.
///
/// `GET /cluster/id` returns a JSON object containing the cluster UUID.
pub fn cluster_routes(cluster_id: Uuid) -> Router {
    Router::new()
        .route(CLUSTER_ID_PATH, get(get_cluster_id))
        .with_state(cluster_id)
}

async fn get_cluster_id(State(cluster_id): State<Uuid>) -> Json<GetClusterIdResponse> {
    Json(GetClusterIdResponse::new(cluster_id))
}

#[cfg(test)]
mod tests {
    use axum::{
        body::to_bytes,
        http::{StatusCode, header::CONTENT_TYPE},
        response::IntoResponse,
    };
    use serde_json::{Value, json};

    use super::*;

    #[tokio::test]
    async fn cluster_id_response_has_the_json_wire_shape() {
        let cluster_id = "12345678-9abc-def0-1234-56789abcdef0";
        let response = get_cluster_id(State(Uuid::parse_str(cluster_id).unwrap()))
            .await
            .into_response();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        let body = to_bytes(response.into_body(), 128).await.unwrap();
        let payload: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload, json!({"cluster_id": cluster_id}));
    }
}
