use std::{io::SeekFrom, sync::Arc};

use anyhow::{Context, Result, ensure};
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt},
};
use transaction_log_exports::{RecordId, RecordLength, SequenceNumber, StreamId};

use crate::storage::StorageProvider;

use super::{
    LogFileId, LogFileOffset, LogFileRange, RecordEndLocation, RecordLocationRange,
    RecordStartLocation, index_writer::INDEX_ENTRY_LEN,
};

const READ_CHUNK_BYTES: u64 = 64 * 1024;

/// Opens a historical range covered by the stream's published checkpoint.
///
/// An absent checkpoint or a range beyond it returns `None`. The returned
/// stream owns its read handles and reports any later open or read failures.
pub(crate) async fn stream_recovered_records(
    storage: Arc<StorageProvider>,
    stream_id: StreamId,
    start: SequenceNumber,
    end: SequenceNumber,
) -> Result<Option<impl Stream<Item = Result<Vec<u8>>> + Send + 'static>> {
    ensure!(start <= end, "historical record range is reversed");
    let Some(checkpoint) = storage.read_checkpoint(stream_id).await? else {
        return Ok(None);
    };
    let checkpoint = checkpoint.end();
    let checkpoint_id = checkpoint.record_id();
    ensure!(
        checkpoint_id.stream_id() == stream_id,
        "checkpoint for stream {stream_id} identifies stream {}",
        checkpoint_id.stream_id(),
    );
    if end > checkpoint_id.sequence_number() {
        return Ok(None);
    }

    let first = RecordId::new(stream_id, start);
    let last = RecordId::new(stream_id, end);
    let start_offset = if LogFileId::record_count_through(first) == 1 {
        LogFileOffset::new(0)
    } else {
        let previous = RecordId::new(stream_id, SequenceNumber::new(start.get() - 1));
        read_index_end(&storage, previous).await?
    };
    let end_offset = read_index_end(&storage, last).await?;
    if LogFileId::from_record_id(last) == checkpoint.log_file_id() {
        let within_checkpoint = if last == checkpoint_id {
            end_offset == checkpoint.offset()
        } else {
            end_offset < checkpoint.offset()
        };
        ensure!(
            within_checkpoint,
            "index disagrees with checkpoint for stream {stream_id}"
        );
    }

    let range = RecordLocationRange::new(
        RecordStartLocation::new(first, start_offset),
        RecordEndLocation::new(last, end_offset),
    )?;
    let mut files = range.iter();
    let first_range = files
        .next()
        .expect("a record range covers at least one file");
    let first_file = open_file_range(&storage, first_range).await?;
    let remaining_files = stream::iter(files)
        .then(move |range| {
            let storage = Arc::clone(&storage);
            async move { open_file_range(&storage, range).await }
        })
        .try_flatten();
    Ok(Some(first_file.chain(remaining_files)))
}

async fn read_index_end(storage: &StorageProvider, record_id: RecordId) -> Result<LogFileOffset> {
    let path = storage.index_file_path(LogFileId::from_record_id(record_id));
    let count = LogFileId::record_count_through(record_id);
    let entry_offset = (count - 1) * INDEX_ENTRY_LEN as u64;
    let end_offset = async {
        let mut index = File::open(&path).await?;
        index.seek(SeekFrom::Start(entry_offset)).await?;
        index.read_u64_le().await
    }
    .await
    .with_context(|| {
        format!(
            "reading index entry for {record_id:?} from {}",
            path.display()
        )
    })?;
    let plausible = (count * RecordLength::MIN.get())..=(count * RecordLength::MAX.get());
    ensure!(
        plausible.contains(&end_offset),
        "invalid index end {end_offset} for {record_id:?} in {}",
        path.display()
    );
    Ok(LogFileOffset::new(end_offset))
}

async fn open_file_range(
    storage: &StorageProvider,
    range: LogFileRange,
) -> Result<impl Stream<Item = Result<Vec<u8>>> + Send + use<>> {
    let file_id = range.log_file_id();
    let zero = LogFileOffset::new(0);
    let (start_offset, end_offset) = match range {
        LogFileRange::FileRange {
            start_offset,
            end_offset,
            ..
        } => (start_offset, end_offset),
        LogFileRange::FilePrefix { end_offset, .. } => (zero, end_offset),
        LogFileRange::FilePostfix { start_offset, .. } => (
            start_offset,
            read_index_end(storage, file_id.last_record_id()).await?,
        ),
        LogFileRange::EntireFile { .. } => (
            zero,
            read_index_end(storage, file_id.last_record_id()).await?,
        ),
    };
    let path = storage.log_file_path(file_id);
    let mut file = File::open(&path)
        .await
        .with_context(|| format!("opening historical log {}", path.display()))?;
    let file_len = file
        .metadata()
        .await
        .with_context(|| format!("reading historical log metadata for {}", path.display()))?
        .len();
    ensure!(
        start_offset < end_offset && end_offset.get() <= file_len,
        "invalid historical span {}..{} in {} (length {file_len})",
        start_offset.get(),
        end_offset.get(),
        path.display()
    );
    file.seek(SeekFrom::Start(start_offset.get()))
        .await
        .with_context(|| format!("seeking historical log {}", path.display()))?;

    let length = end_offset.get() - start_offset.get();
    Ok(stream::try_unfold(
        (file, path, length),
        |(mut file, path, remaining)| async move {
            if remaining == 0 {
                return Ok(None);
            }
            let length = remaining.min(READ_CHUNK_BYTES);
            let mut bytes = vec![0; length as usize];
            file.read_exact(&mut bytes)
                .await
                .with_context(|| format!("reading historical log {}", path.display()))?;
            Ok(Some((bytes, (file, path, remaining - length))))
        },
    ))
}
