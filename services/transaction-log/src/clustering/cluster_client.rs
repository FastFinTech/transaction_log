use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::body::{Body, to_bytes};
use reqwest::{Client, StatusCode, Url, header::ACCEPT, redirect::Policy};
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::configuration::{ClusterMembership, NodeName};

use super::{
    CLUSTER_ID_PATH, CLUSTER_PORT, STREAM_CHECKPOINTS_PATH,
    models::{GetClusterIdResponse, GetStreamCheckpointsResponse},
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CLUSTER_ID_RESPONSE_BYTES: usize = 4 * 1024;
const MAX_CHECKPOINT_RESPONSE_BYTES: usize = 512 * 1024;

struct ClusterNodeUrls {
    master: Url,
    replica1: Url,
    replica2: Url,
}

/// HTTP client for the configured cluster.
pub struct ClusterClient {
    http: Client,
    urls: ClusterNodeUrls,
}

impl ClusterClient {
    /// Builds a client using the node hostnames derived from the membership.
    ///
    /// # Errors
    ///
    /// Returns an error if a node's URL or the HTTP client cannot be built.
    pub fn new(membership: &ClusterMembership) -> Result<Self> {
        let url_for = |node| {
            let hostname = membership.hostname(node);
            Url::parse(&format!("http://{hostname}:{CLUSTER_PORT}")).with_context(|| {
                format!("constructing the cluster URL for {hostname}:{CLUSTER_PORT}")
            })
        };
        Self::with_urls(ClusterNodeUrls {
            master: url_for(NodeName::Master)?,
            replica1: url_for(NodeName::Replica1)?,
            replica2: url_for(NodeName::Replica2)?,
        })
    }

    /// Selects the configured master for subsequent requests.
    pub fn master(&self) -> MasterClient<'_> {
        MasterClient { client: self }
    }

    /// Selects the configured `replica-1` node.
    pub fn replica1(&self) -> ReplicaClient<'_> {
        ReplicaClient {
            client: self,
            url: &self.urls.replica1,
        }
    }

    /// Selects the configured `replica-2` node.
    pub fn replica2(&self) -> ReplicaClient<'_> {
        ReplicaClient {
            client: self,
            url: &self.urls.replica2,
        }
    }

    fn with_urls(urls: ClusterNodeUrls) -> Result<Self> {
        let http = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("building the cluster HTTP client")?;
        Ok(Self { http, urls })
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        base_url: &Url,
        path: &str,
        response_limit: usize,
    ) -> Result<T> {
        let mut url = base_url.clone();
        url.set_path(path);
        let response = self
            .http
            .get(url.clone())
            .header(ACCEPT, "application/json")
            .send()
            .await
            .with_context(|| format!("sending GET {url}"))?;
        ensure!(
            response.status() == StatusCode::OK,
            "GET {url} returned HTTP {}",
            response.status(),
        );

        let body = Body::new(reqwest::Body::from(response));
        let bytes = to_bytes(body, response_limit)
            .await
            .with_context(|| format!("reading the response from GET {url}"))?;
        serde_json::from_slice(&bytes).with_context(|| format!("decoding JSON from GET {url}"))
    }
}

/// Master operations that borrow a [`ClusterClient`].
pub struct MasterClient<'client> {
    client: &'client ClusterClient,
}

impl MasterClient<'_> {
    /// Requests the master's established cluster UUID.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails, the response status differs from
    /// HTTP 200, or the response body is invalid.
    pub async fn get_cluster_id(&self) -> Result<Uuid> {
        let response: GetClusterIdResponse = self
            .client
            .get_json(
                &self.client.urls.master,
                CLUSTER_ID_PATH,
                MAX_CLUSTER_ID_RESPONSE_BYTES,
            )
            .await?;
        Ok(response.cluster_id())
    }
}

/// Operations on one replica that borrow a [`ClusterClient`].
pub struct ReplicaClient<'client> {
    client: &'client ClusterClient,
    url: &'client Url,
}

impl ReplicaClient<'_> {
    /// Fetches the replica's entire recovered checkpoint snapshot for the cluster.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails, the response status differs from
    /// HTTP 200, or the response is oversized or invalid.
    pub async fn get_stream_checkpoints(
        &self,
        cluster_id: Uuid,
    ) -> Result<GetStreamCheckpointsResponse> {
        let path = STREAM_CHECKPOINTS_PATH.replace("{cluster_id}", &cluster_id.to_string());
        self.client
            .get_json(self.url, &path, MAX_CHECKPOINT_RESPONSE_BYTES)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use axum::{Json, Router, response::Redirect, routing::get};
    use serde_json::json;
    use tokio::{net::TcpListener, task::JoinHandle};
    use transaction_log_exports::StreamId;

    use crate::configuration::Hostname;

    use super::*;

    #[test]
    fn derives_all_node_urls_from_cluster_membership() {
        let domain = Hostname::parse(" DB.EXAMPLE. ".into()).unwrap();
        let membership = ClusterMembership::new(NodeName::Replica2, domain);
        let client = ClusterClient::new(&membership).unwrap();
        let master: MasterClient<'_> = client.master();
        assert_eq!(
            master.client.urls.master.host_str(),
            Some("master.db.example.")
        );
        assert_eq!(master.client.urls.master.port(), Some(CLUSTER_PORT));
        assert_eq!(
            client.replica1().url.host_str(),
            Some("replica-1.db.example.")
        );
        assert_eq!(
            client.replica2().url.host_str(),
            Some("replica-2.db.example.")
        );
    }

    #[tokio::test]
    async fn fetches_checkpoint_snapshots_from_either_replica() {
        let cluster_id = Uuid::parse_str("12345678-9abc-def0-1234-56789abcdef0").unwrap();
        let path = format!("/cluster/{cluster_id}/checkpoints");
        let first_payload = json!({"checkpoints": [{
            "end": {"record_id": {"stream_id": 7, "sequence_number": 0}, "position": 16}
        }]});
        let full_snapshot: Vec<_> = StreamId::all()
            .map(|stream_id| {
                json!({"end": {
                    "record_id": {
                        "stream_id": stream_id.get(), "sequence_number": 9_999_999_999_999_999_u64
                    },
                    "position": 6_553_500_000_u64
                }})
            })
            .collect();
        let second_payload = json!({"checkpoints": full_snapshot});
        assert!(serde_json::to_vec(&second_payload).unwrap().len() > MAX_CLUSTER_ID_RESPONSE_BYTES);

        let (replica1, first_server) = serve_loopback(
            Router::new().route(&path, get(move || async move { Json(first_payload) })),
        )
        .await;
        let (replica2, second_server) = serve_loopback(
            Router::new().route(&path, get(move || async move { Json(second_payload) })),
        )
        .await;
        let client = ClusterClient::with_urls(ClusterNodeUrls {
            master: Url::parse("http://127.0.0.1:0").unwrap(),
            replica1,
            replica2,
        })
        .unwrap();

        let first = client.replica1().get_stream_checkpoints(cluster_id).await;
        let second = client.replica2().get_stream_checkpoints(cluster_id).await;
        for server in [first_server, second_server] {
            server.abort();
            let _ = server.await;
        }

        let first = first.unwrap();
        assert_eq!(first.checkpoints().len(), 1);
        assert_eq!(
            first.checkpoints()[0].end().record_id().stream_id().get(),
            7
        );
        let second = second.unwrap();
        assert!(
            second
                .checkpoints()
                .iter()
                .map(|checkpoint| checkpoint.end().record_id().stream_id())
                .eq(StreamId::all())
        );
    }

    #[tokio::test]
    async fn looks_up_the_masters_uuid() {
        let uuid = Uuid::parse_str("12345678-9abc-def0-1234-56789abcdef0").unwrap();
        let router = Router::new().route(
            "/cluster/id",
            get(|| async { Json(json!({"cluster_id": "12345678-9abc-def0-1234-56789abcdef0"})) }),
        );
        assert_eq!(lookup_from(router).await.unwrap(), uuid);
    }

    #[tokio::test]
    async fn rejects_non_success_and_invalid_json_responses() {
        for (status, body, expected_error) in [
            (
                StatusCode::SERVICE_UNAVAILABLE,
                String::new(),
                "returned HTTP 503",
            ),
            (StatusCode::OK, "{".to_owned(), "decoding JSON"),
            (
                StatusCode::OK,
                "{}".to_owned(),
                "missing field `cluster_id`",
            ),
            (
                StatusCode::OK,
                r#"{"cluster_id":"invalid"}"#.to_owned(),
                "decoding JSON",
            ),
            (
                StatusCode::OK,
                " ".repeat(MAX_CLUSTER_ID_RESPONSE_BYTES + 1),
                "length limit exceeded",
            ),
        ] {
            let router =
                Router::new().route("/cluster/id", get(move || async move { (status, body) }));
            let error = lookup_from(router).await.unwrap_err();
            let message = format!("{error:#}");
            assert!(message.contains(expected_error), "{message}");
        }
    }

    #[tokio::test]
    async fn rejects_a_redirect_to_another_endpoint() {
        let router = Router::new()
            .route(
                "/cluster/id",
                get(|| async { Redirect::temporary("/elsewhere") }),
            )
            .route(
                "/elsewhere",
                get(|| async {
                    Json(json!({"cluster_id": "12345678-9abc-def0-1234-56789abcdef0"}))
                }),
            );
        let error = lookup_from(router).await.unwrap_err();
        assert!(error.to_string().contains("returned HTTP 307"), "{error:#}");
    }

    async fn lookup_from(router: Router) -> Result<Uuid> {
        let (master, server) = serve_loopback(router).await;
        let client = ClusterClient::with_urls(ClusterNodeUrls {
            replica1: master.clone(),
            replica2: master.clone(),
            master,
        })
        .unwrap();
        let result = client.master().get_cluster_id().await;
        server.abort();
        let _ = server.await;
        result
    }

    async fn serve_loopback(router: Router) -> (Url, JoinHandle<()>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (url, server)
    }
}
