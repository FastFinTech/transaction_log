//! Wire models shared by the cluster HTTP client and routes.

use getset::CopyGetters;
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;
use transaction_log_exports::{RecordId, SequenceNumber, StreamId};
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

/// Identifies an inclusive record range to pull from a cluster peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CopyGetters, Deserialize, Serialize)]
#[getset(get_copy = "pub")]
#[serde(try_from = "HistoricalPullPath")]
pub struct HistoricalPullRequest {
    /// Expected cluster UUID of the peer serving the records.
    cluster_id: Uuid,
    /// Logical stream containing both endpoints.
    stream_id: StreamId,
    /// Sequence of the first record to pull.
    start_sequence: SequenceNumber,
    /// Sequence of the last record to pull.
    end_sequence: SequenceNumber,
}

impl HistoricalPullRequest {
    /// Builds a request from the first and last record IDs to pull.
    ///
    /// # Errors
    ///
    /// Returns an error if the IDs belong to different streams or the last
    /// sequence precedes the first one.
    pub fn new(
        cluster_id: Uuid,
        start: RecordId,
        end: RecordId,
    ) -> Result<Self, HistoricalPullRequestError> {
        let stream_id = start.stream_id();
        if stream_id != end.stream_id() {
            return Err(HistoricalPullRequestError::DifferentStreams {
                start: stream_id,
                end: end.stream_id(),
            });
        }
        let start_sequence = start.sequence_number();
        let end_sequence = end.sequence_number();
        if start_sequence > end_sequence {
            return Err(HistoricalPullRequestError::ReversedRange {
                start: start_sequence,
                end: end_sequence,
            });
        }
        Ok(Self {
            cluster_id,
            stream_id,
            start_sequence,
            end_sequence,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoricalPullPath {
    cluster_id: Uuid,
    stream_id: StreamId,
    start_sequence: SequenceNumber,
    end_sequence: SequenceNumber,
}

impl TryFrom<HistoricalPullPath> for HistoricalPullRequest {
    type Error = HistoricalPullRequestError;

    fn try_from(path: HistoricalPullPath) -> Result<Self, Self::Error> {
        Self::new(
            path.cluster_id,
            RecordId::new(path.stream_id, path.start_sequence),
            RecordId::new(path.stream_id, path.end_sequence),
        )
    }
}

/// Invalid endpoints for a historical pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum HistoricalPullRequestError {
    /// The record IDs belong to different streams.
    #[error("historical pull starts in stream {start} and ends in stream {end}")]
    DifferentStreams {
        /// Stream of the first record.
        start: StreamId,
        /// Stream of the last record.
        end: StreamId,
    },
    /// The record IDs specify a reversed sequence range.
    #[error("historical pull starts at sequence {start} after its end {end}")]
    ReversedRange {
        /// Requested first sequence.
        start: SequenceNumber,
        /// Requested last sequence.
        end: SequenceNumber,
    },
}

#[cfg(test)]
mod tests {
    use serde_json::json;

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

    #[test]
    fn historical_pull_has_one_stream_and_inclusive_endpoints() {
        let cluster_id = "12345678-9abc-def0-1234-56789abcdef0";
        let id = RecordId::new(StreamId::new(7).unwrap(), SequenceNumber::MIN);
        let request =
            HistoricalPullRequest::new(Uuid::parse_str(cluster_id).unwrap(), id, id).unwrap();
        let path_fields = json!({
            "cluster_id": cluster_id,
            "stream_id": 7,
            "start_sequence": 0,
            "end_sequence": 0
        });
        assert_eq!(serde_json::to_value(request).unwrap(), path_fields);
        assert_eq!(
            serde_json::from_value::<HistoricalPullRequest>(path_fields).unwrap(),
            request
        );
    }

    #[test]
    fn historical_pull_rejects_different_streams_and_reversed_endpoints() {
        let first = RecordId::new(StreamId::MIN, SequenceNumber::MIN);
        let last = first.next();
        let other = RecordId::new(StreamId::MAX, SequenceNumber::MIN);
        assert!(matches!(
            HistoricalPullRequest::new(Uuid::nil(), first, other),
            Err(HistoricalPullRequestError::DifferentStreams { .. })
        ));
        assert!(matches!(
            HistoricalPullRequest::new(Uuid::nil(), last, first),
            Err(HistoricalPullRequestError::ReversedRange { .. })
        ));
        let reversed = json!({
            "cluster_id": Uuid::nil(),
            "stream_id": 0,
            "start_sequence": 1,
            "end_sequence": 0
        });
        assert!(serde_json::from_value::<HistoricalPullRequest>(reversed).is_err());
    }

    fn checkpoint_for(stream_id: StreamId) -> StreamCheckpoint {
        StreamCheckpoint::new(RecordEndLocation::new(
            RecordId::new(stream_id, SequenceNumber::new(0)),
            LogFilePosition::new(16),
        ))
    }
}
