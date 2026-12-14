#![doc = include_str!("README.md")]

mod index_read_error;
#[allow(clippy::module_inception)] // Keep IndexReader in its own type-named file.
mod index_reader;

pub use index_read_error::IndexReadError;
pub use index_reader::IndexReader;
