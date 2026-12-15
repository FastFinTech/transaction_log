use getset::CopyGetters;
use transaction_log_exports::{RecordId, SequenceNumber};

use super::{LogFileId, LogFileRecordIndex};

/// A record identity expressed as a log file and a zero-based index within it.
///
/// Converting from a [`RecordId`] establishes the assigned file and its matching
/// index. The two components together recover the original ID. They describe
/// the logical assignment without checking whether the record exists on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, CopyGetters)]
#[getset(get_copy = "pub")]
pub struct LogFileRecordId {
    /// Log file assigned to this record.
    log_file_id: LogFileId,
    /// Zero-based record index within the assigned file.
    index: LogFileRecordIndex,
}

impl From<RecordId> for LogFileRecordId {
    fn from(record_id: RecordId) -> Self {
        Self {
            log_file_id: LogFileId::from_record_id(record_id),
            index: LogFileRecordIndex::from(record_id),
        }
    }
}

impl From<LogFileRecordId> for RecordId {
    fn from(file_record_id: LogFileRecordId) -> Self {
        let first = file_record_id.log_file_id.first_record_id();
        // The components came from the same RecordId, so this recovers its sequence.
        let sequence = first.sequence_number().get() + file_record_id.index.get();
        Self::new(first.stream_id(), SequenceNumber::new(sequence))
    }
}

#[cfg(test)]
mod tests {
    use transaction_log_exports::StreamId;

    use super::{LogFileRecordId, RecordId, SequenceNumber};

    #[test]
    fn converts_between_stream_and_file_local_record_ids() {
        let stream_id = StreamId::new(42).unwrap();
        for (sequence, file_number, index) in [
            (0, 0, 0),
            (99_999, 0, 99_999),
            (100_000, 1, 0),
            (100_003, 1, 3),
            (200_000, 2, 0),
        ] {
            let record_id = RecordId::new(stream_id, SequenceNumber::new(sequence));
            let file_record_id = LogFileRecordId::from(record_id);

            assert_eq!(file_record_id.log_file_id().stream_id(), stream_id);
            assert_eq!(
                file_record_id.log_file_id().file_number().get(),
                file_number
            );
            assert_eq!(file_record_id.index().get(), index);
            assert_eq!(RecordId::from(file_record_id), record_id);
        }
    }
}
