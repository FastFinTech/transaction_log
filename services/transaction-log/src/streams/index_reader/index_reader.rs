use std::io::SeekFrom;

use tokio::{
    fs::File,
    io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt},
};
use transaction_log_exports::RecordId;

use crate::streams::{
    LogFileId, LogFilePosition, RecordEndLocation, RecordStartLocation,
    index_writer::INDEX_ENTRY_LEN,
};

use super::IndexReadError;

/// Looks up record boundaries in an owned dense index for one log file.
///
/// The caller supplies the index paired with the file ID. Each lookup decodes
/// the stored offset. The caller establishes which entries are published and
/// whether those offsets identify readable, validated records in the log.
pub struct IndexReader<F = File> {
    file: F,
    file_id: LogFileId,
}

impl IndexReader {
    /// Takes ownership of the open index file for `file_id` without I/O.
    pub fn new(file: File, file_id: LogFileId) -> Self {
        Self { file, file_id }
    }
}

impl<F> IndexReader<F> {
    /// Returns the index source at the cursor position left by the reader.
    pub fn into_inner(self) -> F {
        self.file
    }
}

impl<F: AsyncRead + AsyncSeek + Unpin> IndexReader<F> {
    /// Looks up the inclusive start of a record in this file.
    ///
    /// The first assigned record starts at byte zero. That case needs no I/O.
    /// Later starts come from the preceding record's index entry.
    ///
    /// # Errors
    ///
    /// Returns [`IndexReadError::DifferentFile`] for a record outside this
    /// file. Seek errors and absent or incomplete entries are I/O errors.
    pub async fn read_record_start(
        &mut self,
        record_id: RecordId,
    ) -> Result<RecordStartLocation, IndexReadError> {
        let entry = self.entry_index(record_id)?;
        let position = if entry == 0 {
            LogFilePosition::new(0)
        } else {
            self.read_position(entry - 1).await?
        };
        Ok(RecordStartLocation::new(record_id, position))
    }

    /// Looks up the exclusive end of a record from its own index entry.
    ///
    /// # Errors
    ///
    /// Returns [`IndexReadError::DifferentFile`] for a record outside this
    /// file. Seek errors and absent or incomplete entries are I/O errors.
    pub async fn read_record_end(
        &mut self,
        record_id: RecordId,
    ) -> Result<RecordEndLocation, IndexReadError> {
        let entry = self.entry_index(record_id)?;
        let position = self.read_position(entry).await?;
        Ok(RecordEndLocation::new(record_id, position))
    }

    fn entry_index(&self, record_id: RecordId) -> Result<u64, IndexReadError> {
        if LogFileId::from_record_id(record_id) != self.file_id {
            return Err(IndexReadError::DifferentFile {
                file_id: self.file_id,
                record_id,
            });
        }
        Ok(LogFileId::record_count_through(record_id) - 1)
    }

    async fn read_position(&mut self, entry: u64) -> Result<LogFilePosition, IndexReadError> {
        self.file
            .seek(SeekFrom::Start(entry * INDEX_ENTRY_LEN as u64))
            .await?;
        Ok(LogFilePosition::new(self.file.read_u64_le().await?))
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Cursor};

    use transaction_log_exports::StreamId;

    use super::*;

    #[tokio::test]
    async fn reads_both_boundaries_from_a_nonzero_file() {
        const INDEX: [u8; 16] = [16, 0, 0, 0, 0, 0, 0, 0, 35, 0, 0, 0, 0, 0, 0, 0];
        let file_id = LogFileId::first(StreamId::MIN).next();
        let first = file_id.first_record_id();
        let second = first.next();
        let mut file = Cursor::new(INDEX);
        file.set_position(16);
        let mut reader = IndexReader { file, file_id };

        let start = reader.read_record_start(first).await.unwrap();
        assert_eq!(
            start,
            RecordStartLocation::new(first, LogFilePosition::new(0))
        );
        assert_eq!(reader.file.position(), 16);
        let end = reader.read_record_end(second).await.unwrap();
        assert_eq!(
            end,
            RecordEndLocation::new(second, LogFilePosition::new(35))
        );
        let start = reader.read_record_start(second).await.unwrap();
        assert_eq!(
            start,
            RecordStartLocation::new(second, LogFilePosition::new(16))
        );
        assert_eq!(reader.into_inner().position(), 8);
    }

    #[tokio::test]
    async fn rejects_a_record_outside_the_index_file_before_seeking() {
        let file_id = LogFileId::first(StreamId::MIN);
        let record_id = file_id.next().first_record_id();
        let mut reader = IndexReader {
            file: Cursor::new([0; 8]),
            file_id,
        };

        assert!(matches!(
            reader.read_record_end(record_id).await,
            Err(IndexReadError::DifferentFile { file_id: expected, record_id: rejected })
                if expected == file_id && rejected == record_id
        ));
        assert_eq!(reader.into_inner().position(), 0);
    }

    #[tokio::test]
    async fn reports_incomplete_entries_and_allows_another_lookup() {
        let file_id = LogFileId::first(StreamId::MIN);
        let first = file_id.first_record_id();
        let mut reader = IndexReader {
            file: Cursor::new([16, 0, 0, 0, 0, 0, 0, 0, 35]),
            file_id,
        };

        assert!(matches!(
            reader.read_record_end(first.next()).await,
            Err(IndexReadError::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof
        ));
        assert_eq!(
            reader.read_record_end(first).await.unwrap().position(),
            LogFilePosition::new(16)
        );
    }
}
