use std::io;

use thiserror::Error;
use transaction_log_exports::RecordId;

use crate::streams::LogFileId;

/// Failure to look up a record boundary in a dense index.
#[derive(Debug, Error)]
pub enum IndexReadError {
    /// The requested record belongs to another log file.
    #[error("record {record_id:?} is outside the index for {file_id:?}")]
    DifferentFile {
        /// Log file whose index is open.
        file_id: LogFileId,
        /// Record requested by the caller.
        record_id: RecordId,
    },
    /// Seeking or reading the index entry failed.
    #[error("index file operation failed: {0}")]
    Io(#[from] io::Error),
}
