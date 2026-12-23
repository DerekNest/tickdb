use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("format error: {0}")]
    Format(#[from] format::Error),

    #[error("WAL is damaged at byte {offset}: there are good records after that point")]
    WalDamaged { offset: usize },

    #[error("an earlier write to the WAL failed, flush or reopen the database to go on")]
    WalBroken,

    #[error("manifest corrupt: {0}")]
    ManifestCorrupt(String),

    #[error("segment not found: {0}")]
    SegmentNotFound(String),

    #[error("symbol name too long: {len} bytes (max 65535)")]
    SymbolNameTooLong { len: usize },
}
