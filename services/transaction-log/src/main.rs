#![doc = include_str!("../README.md")]

pub mod clustering;
pub mod configuration;
pub mod messages;
pub mod startup;
pub mod storage;
pub mod streams;

fn main() {
    println!("Transaction Log v{}", env!("CARGO_PKG_VERSION"));
}
