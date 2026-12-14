#![doc = include_str!("README.md")]
#![deny(missing_docs)]

mod application_configuration;

pub use application_configuration::{ApplicationConfiguration, load_configuration};
