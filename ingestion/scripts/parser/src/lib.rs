//! Streaming parser cho raw `git log --numstat -z` và writer Parquet.

pub mod checkpoint;
pub mod config;
pub mod error;
pub mod fingerprint;
pub mod grammar;
pub mod model;
pub mod paths;
pub mod raw_reader;
pub mod runner;
pub mod schema;
pub mod writer;

pub use error::ParserError;
