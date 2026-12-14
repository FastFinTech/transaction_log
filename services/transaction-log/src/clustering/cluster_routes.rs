use std::sync::Arc;

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{StatusCode, header::CONTENT_TYPE},
    response::IntoResponse,
    routing::get,
};
use transaction_log_exports::StreamId;
use uuid::Uuid;

use crate::{storage::StorageProvider, streams::stream_recovered_records};

use super::{
    CLUSTER_ID_PATH, STREAM_CHECKPOINTS_PATH,
    models::{
        GetClusterIdResponse, GetStreamCheckpointsRequest, GetStreamCheckpointsResponse,
        HistoricalPullRequest,
    },
};

const HISTORICAL_PULL_PATH: &str =
    "/cluster/{cluster_id}/streams/{stream_id}/records/{start_sequence}/{end_sequence}";

#[derive(Clone)]
struct ClusterRouteState {
    cluster_id: Uuid,
    storage: Arc<StorageProvider>,
}

/// Registers the cluster identity, checkpoint and historical pull routes.
///
/// The caller completes local stream recovery before serving this router.
pub fn cluster_routes(cluster_id: Uuid, storage: Arc<StorageProvider>) -> Router {
    Router::new()
        .route(CLUSTER_ID_PATH, get(get_cluster_id))
        .route(STREAM_CHECKPOINTS_PATH, get(get_stream_checkpoints))
        .route(HISTORICAL_PULL_PATH, get(pull_historical_records))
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

async fn pull_historical_records(
    State(state): State<ClusterRouteState>,
    Path(request): Path<HistoricalPullRequest>,
) -> Result<impl IntoResponse, StatusCode> {
    if request.cluster_id() != state.cluster_id {
        return Err(StatusCode::NOT_FOUND);
    }

    let records = stream_recovered_records(
        state.storage,
        request.stream_id(),
        request.start_sequence(),
        request.end_sequence(),
    )
    .await
    .map_err(|error| {
        eprintln!("opening historical record range failed: {error:#}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?
    .ok_or(StatusCode::NOT_FOUND)?;

    Ok((
        [(CONTENT_TYPE, "application/octet-stream")],
        Body::from_stream(records),
    ))
}

#[cfg(test)]
mod tests {
    use std::{io, net::Ipv4Addr};

    use axum::http::header::CONTENT_TYPE;
    use serde_json::{Value, json};
    use tokio::{io::AsyncWriteExt, net::TcpListener};
    use transaction_log_exports::{RecordId, RecordWriter, SequenceNumber};

    use crate::{
        storage::test_support::storage_configuration,
        streams::{
            LogFileId, LogFileOffset, RECORDS_PER_FILE, RecordEndLocation, StreamCheckpoint,
        },
    };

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
            json!({"end": {"record_id": {"stream_id": 7, "sequence_number": 0}, "offset": 16}});
        let last =
            json!({"end": {"record_id": {"stream_id": 4095, "sequence_number": 9}, "offset": 160}});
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

    #[tokio::test]
    async fn streams_only_the_requested_historical_records_across_files() {
        const LAST_IN_FIRST: [u8; 16] =
            [16, 0, 7, 0, 159, 134, 1, 0, 0, 0, 0, 0, 117, 133, 159, 46];
        const FIRST_IN_SECOND: [u8; 19] = [
            19, 0, 7, 0, 160, 134, 1, 0, 0, 0, 0, 0, 97, 98, 99, 251, 53, 122, 57,
        ];
        const UNCHECKPOINTED: [u8; 17] = [
            17, 0, 7, 0, 161, 134, 1, 0, 0, 0, 0, 0, 120, 198, 230, 152, 201,
        ];

        let root = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            StorageProvider::new(storage_configuration(root.path()))
                .await
                .unwrap(),
        );
        let cluster_id = Uuid::parse_str("12345678-9abc-def0-1234-56789abcdef0").unwrap();
        let stream_id = StreamId::new(7).unwrap();
        let first_file = LogFileId::first(stream_id);
        let second_file = first_file.next();

        let mut writer = RecordWriter::for_serialization(Vec::new());
        for sequence in 0..RECORDS_PER_FILE {
            let record_id = RecordId::new(stream_id, SequenceNumber::new(sequence));
            writer.write(record_id, |_| Ok::<_, io::Error>(())).unwrap();
        }
        writer.flush_buffer().await.unwrap();
        let mut first_log = writer.into_inner();
        first_log.push(0xaa);
        let first_index: Vec<_> = (1..=RECORDS_PER_FILE)
            .flat_map(|count| (count * 16).to_le_bytes())
            .collect();
        write_pair(&storage, first_file, &first_log, &first_index).await;

        let second_log = [FIRST_IN_SECOND.as_slice(), UNCHECKPOINTED.as_slice()].concat();
        let second_index = [19_u64.to_le_bytes(), 36_u64.to_le_bytes()].concat();
        write_pair(&storage, second_file, &second_log, &second_index).await;
        storage
            .write_checkpoint(&StreamCheckpoint::new(RecordEndLocation::new(
                second_file.first_record_id(),
                LogFileOffset::new(19),
            )))
            .await
            .unwrap();

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = cluster_routes(cluster_id, Arc::clone(&storage));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{address}/cluster/{cluster_id}/streams/7/records");

        let cross_file = format!("{url}/99999/100000");
        let response = client.get(&cross_file).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/octet-stream");
        let expected = [LAST_IN_FIRST.as_slice(), FIRST_IN_SECOND.as_slice()].concat();
        assert_eq!(response.bytes().await.unwrap().as_ref(), expected);

        let response = client
            .get(format!("{url}/100000/100000"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.bytes().await.unwrap().as_ref(), FIRST_IN_SECOND);

        let response = client
            .get(format!("{url}/100000/100001"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        let response = client
            .get(format!("{url}/100000/99999"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let log = storage.log_file_path(second_file);
        let truncated = tokio::fs::OpenOptions::new()
            .write(true)
            .open(&log)
            .await
            .unwrap();
        truncated.set_len(18).await.unwrap();
        drop(truncated);
        if let Ok(response) = client.get(&cross_file).send().await {
            assert_eq!(response.status(), StatusCode::OK);
            assert!(response.bytes().await.is_err());
        }
        let response = client
            .get(format!("{url}/100000/100000"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        server.abort();
        let _ = server.await;
    }

    async fn write_pair(storage: &StorageProvider, id: LogFileId, records: &[u8], entries: &[u8]) {
        let (mut log, mut index) = storage.create_log_and_index(id).await.unwrap();
        log.write_all(records).await.unwrap();
        log.flush().await.unwrap();
        log.sync_data().await.unwrap();
        index.write_all(entries).await.unwrap();
        index.flush().await.unwrap();
        index.sync_data().await.unwrap();
    }
}
