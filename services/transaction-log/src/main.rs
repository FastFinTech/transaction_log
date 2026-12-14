#![doc = include_str!("../README.md")]

pub mod clustering;
pub mod messages;
pub mod raw_configuration;
pub mod startup;
pub mod storage;
pub mod streams;

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    startup::ApplicationConfiguration::load()?;
    println!("Transaction Log v{}", env!("CARGO_PKG_VERSION"));
    Ok(())
}
