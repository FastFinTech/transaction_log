#![doc = include_str!("README.md")]
#![deny(missing_docs)]

mod historical_read;
mod index_reader;
mod index_writer;
mod indexed_log_writer;
pub mod location;
mod stream_checkpoint;
mod stream_initializer;
pub mod validation;

pub(crate) use historical_read::stream_recovered_records;
pub use index_reader::{IndexReadError, IndexReader};
pub use index_writer::{IndexWriteError, IndexWriter};
pub use indexed_log_writer::{AppendOutcome, IndexedLogWriteError, IndexedLogWriter};
pub use location::{
    LogFileId, LogFileIdBoundsError, LogFileNumber, LogFileNumberError, LogFileOffset,
    LogFileRange, LogFileRecordId, LogFileRecordIndex, LogFileRecordIndexError, RECORDS_PER_FILE,
    RecordEndLocation, RecordLocationRange, RecordLocationRangeError, RecordStartLocation,
};
pub use stream_checkpoint::StreamCheckpoint;
pub use stream_initializer::{InitializedStream, StreamInitializer};
pub use validation::{
    IndexFileValidationError, IndexFileValidator, IndexedLogValidationError, IndexedLogValidator,
    LogFileValidationError, LogFileValidator, LogTailError, ValidatedFilePair, ValidatedLogFile,
    ValidationFile,
};
