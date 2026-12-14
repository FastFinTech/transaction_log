use std::{io, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::body::{Body, to_bytes};
use futures_util::TryStreamExt;
use reqwest::{
    Client, RequestBuilder, Response, StatusCode, Url, header::ACCEPT, redirect::Policy,
};
use serde::de::DeserializeOwned;
use tokio::io::AsyncRead;
use tokio_util::io::StreamReader;
use transaction_log_exports::{RecordId, RecordReader};
use uuid::Uuid;

use crate::configuration::{ClusterMembership, NodeName};

use super::{
    CLUSTER_ID_PATH, CLUSTER_PORT, STREAM_CHECKPOINTS_PATH,
    models::{GetClusterIdResponse, GetStreamCheckpointsResponse, HistoricalPullRequest},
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
            .connect_timeout(REQUEST_TIMEOUT)
            .read_timeout(REQUEST_TIMEOUT)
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
        let response = self
            .send_get(
                self.get_request(base_url, path)
                    .header(ACCEPT, "application/json")
                    .timeout(REQUEST_TIMEOUT),
            )
            .await?;
        let url = response.url().clone();
        let body = Body::new(reqwest::Body::from(response));
        let bytes = to_bytes(body, response_limit)
            .await
            .with_context(|| format!("reading the response from GET {url}"))?;
        serde_json::from_slice(&bytes).with_context(|| format!("decoding JSON from GET {url}"))
    }

    async fn pull_historical_records(
        &self,
        base_url: &Url,
        request: HistoricalPullRequest,
    ) -> Result<RecordReader<impl AsyncRead + Unpin + Send + use<>>> {
        let path = format!(
            "/cluster/{}/streams/{}/records/{}/{}",
            request.cluster_id(),
            request.stream_id(),
            request.start_sequence(),
            request.end_sequence(),
        );
        let response = self
            .send_get(
                self.get_request(base_url, &path)
                    .header(ACCEPT, "application/octet-stream"),
            )
            .await?;
        let chunks = response.bytes_stream().map_err(io::Error::other);
        Ok(RecordReader::new(StreamReader::new(chunks)))
    }

    fn get_request(&self, base_url: &Url, path: &str) -> RequestBuilder {
        let mut url = base_url.clone();
        url.set_path(path);
        self.http.get(url)
    }

    async fn send_get(&self, request: RequestBuilder) -> Result<Response> {
        let request = request
            .build()
            .context("building the cluster GET request")?;
        let url = request.url().clone();
        let response = self
            .http
            .execute(request)
            .await
            .with_context(|| format!("sending GET {url}"))?;
        ensure!(
            response.status() == StatusCode::OK,
            "GET {url} returned HTTP {}",
            response.status(),
        );

        Ok(response)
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

    /// Opens a reader over an inclusive range of records from the master.
    ///
    /// The caller checks that records belong to the requested stream and cover
    /// the requested sequence range in order.
    ///
    /// # Errors
    ///
    /// Returns an error if the range is invalid or the server fails to return HTTP 200.
    pub async fn pull_historical_records(
        &self,
        cluster_id: Uuid,
        start: RecordId,
        end: RecordId,
    ) -> Result<RecordReader<impl AsyncRead + Unpin + Send + use<>>> {
        let request = HistoricalPullRequest::new(cluster_id, start, end)?;
        self.client
            .pull_historical_records(&self.client.urls.master, request)
            .await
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

    /// Opens a reader over an inclusive range of records from this replica.
    ///
    /// The caller checks that records belong to the requested stream and cover
    /// the requested sequence range in order.
    ///
    /// # Errors
    ///
    /// Returns an error if the range is invalid or the server fails to return HTTP 200.
    pub async fn pull_historical_records(
        &self,
        cluster_id: Uuid,
        start: RecordId,
        end: RecordId,
    ) -> Result<RecordReader<impl AsyncRead + Unpin + Send + use<>>> {
        let request = HistoricalPullRequest::new(cluster_id, start, end)?;
        self.client.pull_historical_records(self.url, request).await
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, net::Ipv4Addr};

    use axum::{Json, Router, body::Bytes, http::HeaderMap, response::Redirect, routing::get};
    use futures_util::stream;
    use serde_json::json;
    use tokio::{net::TcpListener, task::JoinHandle};
    use transaction_log_exports::{SequenceNumber, StreamId};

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
    async fn reads_binary_history_from_master_and_replica() {
        const RECORD: [u8; 16] = [16, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 215, 226, 50, 73];
        let cluster_id = Uuid::parse_str("12345678-9abc-def0-1234-56789abcdef0").unwrap();
        let id = RecordId::new(StreamId::new(7).unwrap(), SequenceNumber::MIN);
        let path = format!("/cluster/{cluster_id}/streams/7/records/0/0");
        let router = Router::new().route(
            &path,
            get(|headers: HeaderMap| async move {
                assert_eq!(headers[ACCEPT], "application/octet-stream");
                let chunks = stream::iter([
                    Ok::<_, Infallible>(Bytes::from_static(&RECORD[..5])),
                    Ok(Bytes::from_static(&RECORD[5..])),
                ]);
                Body::from_stream(chunks)
            }),
        );
        let (url, server) = serve_loopback(router).await;

        let (master_reader, replica_reader) = {
            let client = ClusterClient::with_urls(ClusterNodeUrls {
                master: url.clone(),
                replica1: url.clone(),
                replica2: url,
            })
            .unwrap();
            let master = client
                .master()
                .pull_historical_records(cluster_id, id, id)
                .await
                .unwrap();
            let replica = client
                .replica1()
                .pull_historical_records(cluster_id, id, id)
                .await
                .unwrap();
            (master, replica)
        };
        assert_single_record(master_reader, id).await;
        assert_single_record(replica_reader, id).await;
        server.abort();
        let _ = server.await;
    }

    async fn assert_single_record(mut reader: RecordReader<impl AsyncRead + Unpin>, id: RecordId) {
        assert!(reader.wait_to_read().await.unwrap());
        assert_eq!(reader.try_read_next().unwrap().unwrap().id(), id);
        assert!(!reader.wait_to_read().await.unwrap());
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
