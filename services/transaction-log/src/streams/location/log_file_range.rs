use super::{LogFileId, LogFileOffset};

/// Identifies one log file and the portion of it to read.
///
/// [`super::RecordLocationRange::iter`] yields one range per file.
/// Explicit starts are inclusive and explicit ends exclusive, measured in bytes
/// from the beginning of that log file. Explicit offsets use [`LogFileOffset`];
/// zero is the implicit file start.
///
/// A postfix or entire file ends at the complete, validated end of the file's
/// assigned records. The reader resolves that boundary from trusted
/// file/index metadata. It must not substitute a guessed maximum byte size or
/// an unvalidated physical EOF. This enum performs no file I/O or validation.
///
/// ```
/// use transaction_log::streams::{LogFileId, LogFileOffset, LogFileRange};
/// use transaction_log_exports::StreamId;
///
/// let file_id = LogFileId::first(StreamId::MIN);
/// let range = LogFileRange::FileRange {
///     file_id,
///     start_offset: LogFileOffset::new(4_294_967_296),
///     end_offset: LogFileOffset::new(4_294_967_312),
/// };
/// assert_eq!(range.log_file_id(), file_id);
/// if let LogFileRange::FileRange { start_offset, end_offset, .. } = range {
///     assert_eq!(start_offset.get(), 4_294_967_296);
///     assert_eq!(end_offset.get(), 4_294_967_312);
/// }
/// ```
///
/// A record length cannot be supplied as a range boundary:
///
/// ```compile_fail,E0308
/// use transaction_log::streams::{LogFileId, LogFileRange};
/// use transaction_log_exports::{RecordLength, StreamId};
///
/// let range = LogFileRange::FilePrefix {
///     file_id: LogFileId::first(StreamId::MIN),
///     end_offset: RecordLength::MIN,
/// };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFileRange {
    /// Both boundaries are known because the requested records share one file.
    FileRange {
        /// Log file containing both boundaries.
        file_id: LogFileId,
        /// Inclusive offset of the first requested record.
        start_offset: LogFileOffset,
        /// Exclusive offset immediately after the last requested record's CRC.
        end_offset: LogFileOffset,
    },
    /// First file of a multi-file range, from the supplied start through its end.
    FilePostfix {
        /// Log file containing the start offset.
        file_id: LogFileId,
        /// Inclusive offset of the first requested record.
        start_offset: LogFileOffset,
    },
    /// Intermediate file, from byte zero through its validated record end.
    EntireFile {
        /// Log file to read in full.
        file_id: LogFileId,
    },
    /// Last file of a multi-file range, from byte zero through the supplied end.
    FilePrefix {
        /// Log file containing the end offset.
        file_id: LogFileId,
        /// Exclusive offset immediately after the last requested record's CRC.
        end_offset: LogFileOffset,
    },
}

impl LogFileRange {
    /// Returns the log file to read for this portion.
    pub const fn log_file_id(self) -> LogFileId {
        match self {
            Self::FileRange { file_id, .. }
            | Self::FilePostfix { file_id, .. }
            | Self::EntireFile { file_id }
            | Self::FilePrefix { file_id, .. } => file_id,
        }
    }
}
