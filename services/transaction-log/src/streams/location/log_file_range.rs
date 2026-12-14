use super::LogFileOffset;

/// Which bytes to read from the file paired with this value by a range iterator.
///
/// [`super::RecordLocationRange::iter`] returns `(LogFileId, LogFileRange)` items.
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
/// use transaction_log::streams::{LogFileOffset, LogFileRange};
///
/// let range = LogFileRange::FileRange {
///     start_offset: LogFileOffset::new(4_294_967_296),
///     end_offset: LogFileOffset::new(4_294_967_312),
/// };
/// if let LogFileRange::FileRange { start_offset, end_offset } = range {
///     assert_eq!(start_offset.get(), 4_294_967_296);
///     assert_eq!(end_offset.get(), 4_294_967_312);
/// }
/// ```
///
/// A record length cannot be supplied as a range boundary:
///
/// ```compile_fail,E0308
/// use transaction_log::streams::LogFileRange;
/// use transaction_log_exports::RecordLength;
///
/// let range = LogFileRange::FilePrefix { end_offset: RecordLength::MIN };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFileRange {
    /// Both boundaries are known because the requested records share one file.
    FileRange {
        /// Inclusive offset of the first requested record.
        start_offset: LogFileOffset,
        /// Exclusive offset immediately after the last requested record's CRC.
        end_offset: LogFileOffset,
    },
    /// First file of a multi-file range, from the supplied start through its end.
    FilePostfix {
        /// Inclusive offset of the first requested record.
        start_offset: LogFileOffset,
    },
    /// Intermediate file, from byte zero through its validated record end.
    EntireFile,
    /// Last file of a multi-file range, from byte zero through the supplied end.
    FilePrefix {
        /// Exclusive offset immediately after the last requested record's CRC.
        end_offset: LogFileOffset,
    },
}
