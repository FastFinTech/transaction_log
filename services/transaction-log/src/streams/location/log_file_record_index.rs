use getset::CopyGetters;
use thiserror::Error;
use transaction_log_exports::{RecordId, SequenceNumber};

use super::RECORDS_PER_FILE;

/// A zero-based index among the records assigned to a log file.
///
/// Index zero identifies the first assigned record. A
/// [`super::LogFileRecordId`] pairs this index with the file it refers to.
/// Numeric ordering gives record order when both indexes refer to the same file.
/// Conversion from [`SequenceNumber`] or [`RecordId`] gives the index in the
/// sequence's assigned file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogFileRecordIndex(u64);

impl LogFileRecordIndex {
    /// Checks a raw zero-based index against [`RECORDS_PER_FILE`].
    ///
    /// # Errors
    ///
    /// Returns [`LogFileRecordIndexError`] if `value` is at or above the limit.
    pub const fn new(value: u64) -> Result<Self, LogFileRecordIndexError> {
        if value >= RECORDS_PER_FILE {
            return Err(LogFileRecordIndexError { value });
        }
        Ok(Self(value))
    }

    /// Returns the zero-based record index as an integer.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<SequenceNumber> for LogFileRecordIndex {
    #[inline]
    fn from(sequence_number: SequenceNumber) -> Self {
        Self(sequence_number.get() % RECORDS_PER_FILE)
    }
}

impl From<RecordId> for LogFileRecordIndex {
    #[inline]
    fn from(record_id: RecordId) -> Self {
        Self::from(record_id.sequence_number())
    }
}

/// A raw record index outside the configured range of positions in a log file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error, CopyGetters)]
#[getset(get_copy = "pub")]
#[error(
    "log file record index {value} is outside the supported range 0..={}",
    RECORDS_PER_FILE - 1
)]
pub struct LogFileRecordIndexError {
    /// Rejected raw record index.
    value: u64,
}

#[cfg(test)]
mod tests {
    use transaction_log_exports::StreamId;

    use super::{LogFileRecordIndex, RecordId, SequenceNumber};

    #[test]
    fn checks_raw_values_against_the_file_index_bounds() {
        for value in [0, 99_999] {
            assert_eq!(LogFileRecordIndex::new(value).unwrap().get(), value);
        }

        for value in [100_000, u64::MAX] {
            assert_eq!(LogFileRecordIndex::new(value).unwrap_err().value(), value);
        }
    }

    #[test]
    fn orders_indexes_by_record_number() {
        let first = LogFileRecordIndex::new(0).unwrap();
        let later = LogFileRecordIndex::new(9).unwrap();

        assert!(first < later);
        assert!(later.cmp(&first).is_gt());
    }

    #[test]
    fn sequence_numbers_and_record_ids_map_to_the_assigned_file_index() {
        for (sequence, index) in [(0, 0), (99_999, 99_999), (100_000, 0), (200_003, 3)] {
            let sequence_number = SequenceNumber::new(sequence);
            assert_eq!(LogFileRecordIndex::from(sequence_number).get(), index);

            for stream_id in [StreamId::MIN, StreamId::MAX] {
                let record_id = RecordId::new(stream_id, sequence_number);
                assert_eq!(LogFileRecordIndex::from(record_id).get(), index);
            }
        }
    }
}
