use getset::CopyGetters;
use serde::{Deserialize, Serialize};
use transaction_log_exports::RecordId;

use super::{LogFileId, LogFileOffset, RecordStartLocation};

/// The exclusive byte end of a record within its assigned log file.
///
/// `record_id` identifies the last included record, and `offset` is immediately
/// after its complete encoding, including the CRC. It is the value of that
/// record's dense-index entry. It can precede physical EOF when newer records
/// follow, and it stays in this record's file even at a file boundary.
///
/// This immutable metadata value stores a resolver's result without inspecting
/// storage. It establishes no record validity, file existence or durability and
/// is not a stream checkpoint. Pair it with [`super::RecordStartLocation`] to
/// construct a [`super::RecordLocationRange`]. The distinct endpoint types prevent
/// accidentally swapping their roles.
///
/// Serde uses named `record_id` and `offset` fields. Deserialization validates
/// the nested identifiers and the offset's `u64` representation, and rejects
/// missing, duplicate or unknown object fields. It does not verify the offset against storage.
/// The endpoint's role comes from its Rust type or enclosing field, not a type
/// tag in the serialized data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CopyGetters, Serialize, Deserialize)]
#[getset(get_copy = "pub")]
#[serde(deny_unknown_fields)]
pub struct RecordEndLocation {
    /// Record whose complete encoding ends at this exclusive offset.
    record_id: RecordId,
    /// Exclusive byte offset from the beginning of that record's log file.
    offset: LogFileOffset,
}

impl RecordEndLocation {
    /// Stores the supplied identity and offset without validation or file I/O.
    ///
    /// The file/index resolver must establish that this is the actual end of
    /// the record. The model does not substitute partial numeric validation for
    /// reading storage. [`super::RecordLocationRange::new`] checks this endpoint's
    /// relationship to a start, including rejecting a zero end offset.
    pub const fn new(record_id: RecordId, offset: LogFileOffset) -> Self {
        Self { record_id, offset }
    }

    /// Returns the file containing this record and its exclusive end offset.
    ///
    /// It does not advance to the next record or file, so the helper remains
    /// usable at the maximum sequence number. No file identity is stored twice.
    pub fn log_file_id(self) -> LogFileId {
        LogFileId::from_record_id(self.record_id)
    }

    /// Derives the next record's inclusive start.
    ///
    /// Preserves this exclusive byte offset within the same file. When the next
    /// record belongs to a new file, its start offset is zero. This only derives
    /// metadata: it does not prove the next record exists or validate either offset.
    ///
    /// # Panics
    ///
    /// Panics at sequence exhaustion through [`RecordId::next`], in debug and release.
    pub fn next_record_start(self) -> RecordStartLocation {
        let next_id = self.record_id.next();
        let offset = if LogFileId::from_record_id(next_id) == self.log_file_id() {
            self.offset
        } else {
            LogFileOffset::new(0)
        };
        RecordStartLocation::new(next_id, offset)
    }
}

#[cfg(test)]
mod tests {
    use transaction_log_exports::{SequenceNumber, StreamId};

    use super::{LogFileOffset, RecordEndLocation, RecordId};

    #[test]
    fn next_start_preserves_offsets_or_resets_at_file_boundaries_without_wrapping() {
        for stream in [StreamId::MIN, StreamId::MAX] {
            for (sequence, offset, next_sequence, next_offset, next_file) in [
                (0, 16, 1, 16, 0),
                (99_998, u64::MAX, 99_999, u64::MAX, 0),
                (99_999, 6_553_500_000, 100_000, 0, 1),
                (100_000, 0, 100_001, 0, 1),
                (199_999, 32, 200_000, 0, 2),
                (u64::MAX - 1, 42, u64::MAX, 42, 184_467_440_737_095),
            ] {
                let end = RecordEndLocation::new(
                    RecordId::new(stream, SequenceNumber::new(sequence)),
                    LogFileOffset::new(offset),
                );
                let start = end.next_record_start();
                assert_eq!(
                    start.record_id(),
                    RecordId::new(stream, SequenceNumber::new(next_sequence))
                );
                assert_eq!(start.offset(), LogFileOffset::new(next_offset));
                assert_eq!(start.log_file_id().file_number().get(), next_file);
            }
        }
    }

    #[test]
    fn next_start_panics_at_exhaustion_like_record_id_next() {
        for stream in [StreamId::MIN, StreamId::MAX] {
            for offset in [0, u64::MAX] {
                let id = RecordId::new(stream, SequenceNumber::MAX);
                let end = RecordEndLocation::new(id, LogFileOffset::new(offset));
                let expected = std::panic::catch_unwind(|| id.next()).unwrap_err();
                let actual = std::panic::catch_unwind(|| end.next_record_start()).unwrap_err();
                let message = |panic: &Box<dyn std::any::Any + Send>| {
                    panic
                        .downcast_ref::<&str>()
                        .map(|message| (*message).to_owned())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        .expect("sequence exhaustion uses a string panic")
                };
                assert_eq!(message(&actual), message(&expected));
            }
        }
    }

    #[test]
    fn exclusive_ends_stay_in_the_last_included_records_file() {
        for stream_id in [StreamId::MIN, StreamId::MAX] {
            for (sequence, offset, file_number) in [
                (0, 16, 0),
                // Completing file zero does not move its endpoint into file one.
                (99_999, 6_553_500_000, 0),
                (100_000, 16, 1),
                (u64::MAX, 3_382_654_560, 184_467_440_737_095),
            ] {
                let record_id = RecordId::new(stream_id, SequenceNumber::new(sequence));
                let location = RecordEndLocation::new(record_id, LogFileOffset::new(offset));

                assert_eq!(location.record_id(), record_id);
                assert_eq!(location.offset(), LogFileOffset::new(offset));
                assert_eq!(location.log_file_id().stream_id(), stream_id);
                assert_eq!(location.log_file_id().file_number().get(), file_number);
            }
        }
    }

    #[test]
    fn json_uses_named_fields_and_round_trips_through_io() {
        let json = r#"{"record_id":{"stream_id":42,"sequence_number":99999},"offset":6553500000}"#;
        let location = RecordEndLocation::new(
            RecordId::new(StreamId::new(42).unwrap(), SequenceNumber::new(99_999)),
            LogFileOffset::new(6_553_500_000),
        );
        let mut bytes = Vec::new();
        serde_json::to_writer(&mut bytes, &location).unwrap();
        assert_eq!(bytes, json.as_bytes());
        assert_eq!(
            serde_json::from_reader::<_, RecordEndLocation>(bytes.as_slice()).unwrap(),
            location
        );
    }

    #[test]
    fn json_preserves_numeric_limits_without_claiming_storage_validity() {
        // Zero cannot be a real record end; accepting it here leaves storage
        // validation to the resolver, just as the metadata constructor does.
        for (json, record_id, offset) in [
            (
                r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":0}"#,
                RecordId::new(StreamId::MIN, SequenceNumber::MIN),
                0,
            ),
            (
                r#"{"record_id":{"stream_id":4095,"sequence_number":18446744073709551615},"offset":18446744073709551615}"#,
                RecordId::new(StreamId::MAX, SequenceNumber::MAX),
                u64::MAX,
            ),
        ] {
            let location = RecordEndLocation::new(record_id, LogFileOffset::new(offset));
            assert_eq!(serde_json::to_string(&location).unwrap(), json);
            assert_eq!(
                serde_json::from_str::<RecordEndLocation>(json).unwrap(),
                location
            );
        }
    }

    #[test]
    fn json_rejects_incomplete_ambiguous_and_invalid_metadata() {
        for json in [
            r#"{}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0}}"#,
            r#"{"offset":16}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"position":16}"#,
            r#"{"record_id":null,"offset":16}"#,
            r#"{"record_id":{"stream_id":4096,"sequence_number":0},"offset":16}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":-1},"offset":16}"#,
            r#"{"record_id":{"stream_id":0},"offset":16}"#,
            r#"{"record_id":{"stream_id":0,"stream_id":1,"sequence_number":0},"offset":16}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":-1}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":1.5}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":18446744073709551616}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":null}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":"16"}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":16,"offset":32}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"record_id":{"stream_id":1,"sequence_number":0},"offset":16}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0,"extra":0},"offset":16}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":16,"extra":0}"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":16"#,
            r#"{"record_id":{"stream_id":0,"sequence_number":0},"offset":16} trailing"#,
        ] {
            assert!(
                serde_json::from_str::<RecordEndLocation>(json).is_err(),
                "{json}"
            );
        }
    }
}
