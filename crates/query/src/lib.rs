pub mod agg;
pub mod asof;
pub mod batch;
pub mod builder;
// The ordered parallel map lives in `format` so the segment writer can use
// it too; this keeps `crate::parallel` working here.
use format::parallel;
pub mod scan;

mod error;
pub use agg::{Bar, TopNEntry};
pub use asof::AsOfRow;
pub use builder::Db;
pub use error::Error;
