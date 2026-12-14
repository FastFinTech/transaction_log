use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::body::{Body, to_bytes};
use reqwest::{Client, StatusCode, Url, header::ACCEPT, redirect::Policy};
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::configuration::{ClusterMembership, NodeName};

use super::{CLUSTER_ID_PATH, CLUSTER_PORT, models::GetClusterIdResponse};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_JSON_RESPONSE_BYTES: usize = 4 * 1024;

/// HTTP client for the configured cluster.
pub struct ClusterClient {
    http: Client,
    master_url: Url,
}

impl ClusterClient {
    /// Builds a client using the master hostname derived from the membership.
    ///
    /// # Errors
    ///
    /// Returns an error if the master's URL or the HTTP client cannot be built.
    pub fn new(membership: &ClusterMembership) -> Result<Self> {
        let master = membership.hostname(NodeName::Master);
        let master_url = Url::parse(&format!("http://{master}:{CLUSTER_PORT}"))
            .with_context(|| format!("constructing the cluster URL for {master}:{CLUSTER_PORT}"))?;
        Self::with_master_url(master_url)
    }

    /// Selects the configured master for subsequent requests.
    pub fn master(&self) -> MasterClient<'_> {
        MasterClient { client: self }
    }

    fn with_master_url(master_url: Url) -> Result<Self> {
        let http = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("building the cluster HTTP client")?;
        Ok(Self { http, master_url })
    }

    async fn get_json<T: DeserializeOwned>(&self, base_url: &Url, path: &str) -> Result<T> {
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
        let bytes = to_bytes(body, MAX_JSON_RESPONSE_BYTES)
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
            .get_json(&self.client.master_url, CLUSTER_ID_PATH)
            .await?;
        Ok(response.cluster_id())
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use axum::{Json, Router, response::Redirect, routing::get};
    use serde_json::json;
    use tokio::net::TcpListener;

    use crate::{clustering::cluster_routes, configuration::Hostname};

    use super::*;

    #[test]
    fn selects_the_master_from_replica_membership() {
        let domain = Hostname::parse(" DB.EXAMPLE. ".into()).unwrap();
        let membership = ClusterMembership::new(NodeName::Replica2, domain);
        let client = ClusterClient::new(&membership).unwrap();
        let master: MasterClient<'_> = client.master();
        assert_eq!(
            master.client.master_url.host_str(),
            Some("master.db.example.")
        );
        assert_eq!(master.client.master_url.port(), Some(CLUSTER_PORT));
    }

    #[tokio::test]
    async fn looks_up_the_masters_uuid() {
        let uuid = Uuid::parse_str("12345678-9abc-def0-1234-56789abcdef0").unwrap();
        assert_eq!(lookup_from(cluster_routes(uuid)).await.unwrap(), uuid);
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
                " ".repeat(MAX_JSON_RESPONSE_BYTES + 1),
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
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let master_url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let client = ClusterClient::with_master_url(master_url).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let result = client.master().get_cluster_id().await;
        server.abort();
        let _ = server.await;
        result
    }
}
