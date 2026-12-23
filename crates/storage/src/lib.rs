pub mod compaction;
pub mod engine;
mod files;
pub mod manifest;
pub mod memtable;
pub mod mmap;
pub mod wal;

mod error;
pub use compaction::COMPACTION_TRIGGER;
pub use engine::{Engine, ScanUnit};
pub use error::Error;
pub use wal::FsyncPolicy;

// Re-export the scan output types for downstream crates.
pub use format::segment::{ColumnBatch, RawBlock};
