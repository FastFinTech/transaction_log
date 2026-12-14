//! Wire models shared by the cluster HTTP client and routes.

use getset::CopyGetters;
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;
use transaction_log_exports::StreamId;
use uuid::Uuid;

use crate::streams::StreamCheckpoint;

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

/// Requests a node's recovered checkpoints for all streams in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CopyGetters, Deserialize, Serialize)]
#[getset(get_copy = "pub")]
#[serde(deny_unknown_fields)]
pub struct GetStreamCheckpointsRequest {
    /// Expected cluster UUID of the node being queried.
    cluster_id: Uuid,
}

impl GetStreamCheckpointsRequest {
    /// Builds a snapshot request for the specified cluster.
    pub const fn new(cluster_id: Uuid) -> Self {
        Self { cluster_id }
    }
}

/// Complete snapshot of a node's recovered stream checkpoints.
///
/// Each entry identifies its stream. An omitted stream has no checkpoint, and
/// an empty array represents a node with no checkpoints. Each stream can appear
/// at most once.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GetStreamCheckpointsResponse {
    #[serde(deserialize_with = "deserialize_checkpoints")]
    checkpoints: Vec<StreamCheckpoint>,
}

impl GetStreamCheckpointsResponse {
    /// Builds a snapshot from all checkpoints published by the node's recovery.
    ///
    /// # Errors
    ///
    /// Returns an error if more than one checkpoint identifies the same stream.
    pub fn new(checkpoints: Vec<StreamCheckpoint>) -> Result<Self, DuplicateStreamCheckpointError> {
        let mut seen = [false; StreamId::COUNT];
        for checkpoint in &checkpoints {
            let stream_id = checkpoint.end().record_id().stream_id();
            let seen_stream = &mut seen[usize::from(stream_id.get())];
            if *seen_stream {
                return Err(DuplicateStreamCheckpointError { stream_id });
            }
            *seen_stream = true;
        }
        Ok(Self { checkpoints })
    }

    /// Returns the checkpoints published by the reporting node.
    pub fn checkpoints(&self) -> &[StreamCheckpoint] {
        &self.checkpoints
    }
}

/// More than one checkpoint claims the same stream in a node's snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CopyGetters, Error)]
#[getset(get_copy = "pub")]
#[error("duplicate checkpoint for stream {stream_id}")]
pub struct DuplicateStreamCheckpointError {
    /// Stream with more than one checkpoint in the response.
    stream_id: StreamId,
}

fn deserialize_checkpoints<'de, D>(deserializer: D) -> Result<Vec<StreamCheckpoint>, D::Error>
where
    D: Deserializer<'de>,
{
    let checkpoints = Vec::deserialize(deserializer)?;
    GetStreamCheckpointsResponse::new(checkpoints)
        .map(|response| response.checkpoints)
        .map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use transaction_log_exports::{RecordId, SequenceNumber};

    use crate::streams::{LogFilePosition, RecordEndLocation};

    use super::*;

    #[test]
    fn checkpoint_request_uses_cluster_id() {
        let cluster_id = "12345678-9abc-def0-1234-56789abcdef0";
        let request = GetStreamCheckpointsRequest::new(Uuid::parse_str(cluster_id).unwrap());
        let payload = json!({"cluster_id": cluster_id});

        assert_eq!(serde_json::to_value(request).unwrap(), payload);
        let decoded: GetStreamCheckpointsRequest = serde_json::from_value(payload).unwrap();
        assert_eq!(decoded.cluster_id(), request.cluster_id());
    }

    #[test]
    fn checkpoint_snapshot_is_a_sparse_array() {
        let checkpoint = checkpoint_for(StreamId::new(7).unwrap());
        let payload = json!({"checkpoints": [{
            "end": {
                "record_id": {"stream_id": 7, "sequence_number": 0},
                "position": 16
            }
        }]});
        let response = GetStreamCheckpointsResponse::new(vec![checkpoint]).unwrap();

        assert_eq!(serde_json::to_value(response).unwrap(), payload);
        let decoded: GetStreamCheckpointsResponse = serde_json::from_value(payload).unwrap();
        assert_eq!(decoded.checkpoints(), &[checkpoint]);

        let empty = GetStreamCheckpointsResponse::new(Vec::new()).unwrap();
        assert_eq!(
            serde_json::to_value(empty).unwrap(),
            json!({"checkpoints": []})
        );
        assert!(serde_json::from_str::<GetStreamCheckpointsResponse>("{}").is_err());
    }

    #[test]
    fn checkpoint_snapshot_rejects_repeated_stream_ids() {
        let stream_id = StreamId::new(7).unwrap();
        let checkpoint = checkpoint_for(stream_id);
        let error = GetStreamCheckpointsResponse::new(vec![checkpoint, checkpoint]).unwrap_err();
        assert_eq!(error.stream_id(), stream_id);

        let duplicate = json!({"checkpoints": [checkpoint, checkpoint]});
        let error = serde_json::from_value::<GetStreamCheckpointsResponse>(duplicate).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("duplicate checkpoint for stream 7")
        );
    }

    fn checkpoint_for(stream_id: StreamId) -> StreamCheckpoint {
        StreamCheckpoint::new(RecordEndLocation::new(
            RecordId::new(stream_id, SequenceNumber::new(0)),
            LogFilePosition::new(16),
        ))
    }
}
