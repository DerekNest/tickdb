use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("storage error: {0}")]
    Storage(#[from] storage::Error),

    #[error("invalid interval: {0} ns (must be > 0)")]
    InvalidInterval(i64),

    #[error("invalid time range: start {start} > end {end}")]
    InvalidRange { start: i64, end: i64 },

    #[error("the volume of the bar at {bar_ts} is too large for 64 bits")]
    VolumeOverflow { bar_ts: i64 },

    #[error("symbol not found: {0}")]
    SymbolNotFound(String),

    #[error("as-of join: tolerance must be ≥ 0, got {0}")]
    InvalidTolerance(i64),
}

/// A column that fails to decode inside a query kernel is reported exactly
/// as a block that failed to decode inside `Engine::scan` always was.
impl From<format::Error> for Error {
    fn from(e: format::Error) -> Self {
        Error::Storage(storage::Error::Format(e))
    }
}
