#![doc = include_str!("README.md")]

mod log_file_id;
mod log_file_number;
mod log_file_offset;
mod log_file_range;
mod log_file_record_id;
mod log_file_record_index;
mod record_end_location;
mod record_location_range;
mod record_start_location;

pub use log_file_id::{LogFileId, LogFileIdBoundsError};
pub use log_file_number::{LogFileNumber, LogFileNumberError, RECORDS_PER_FILE};
pub use log_file_offset::LogFileOffset;
pub use log_file_range::LogFileRange;
pub use log_file_record_id::LogFileRecordId;
pub use log_file_record_index::{LogFileRecordIndex, LogFileRecordIndexError};
pub use record_end_location::RecordEndLocation;
pub use record_location_range::{RecordLocationRange, RecordLocationRangeError};
pub use record_start_location::RecordStartLocation;
