use crate::error::Error;
use format::types::SymbolId;
/// Range scan operator.
///
/// Yields `ColumnBatch`es for `(symbol_id, ts_start..=ts_end)`.
/// Sources: all open segments (zone-map pruned) merged with the memtable.
///
/// The batches come in time order, hold only rows in the range, and hold
/// every trade once, whatever segments it is in (see `Engine::scan_units`).
/// The OHLCV and as-of operators rely on that.
use storage::{ColumnBatch, Engine};

/// A lazy iterator over `ColumnBatch`es from the engine.
pub struct Scan<'e> {
    inner: Box<dyn Iterator<Item = Result<ColumnBatch, storage::Error>> + 'e>,
}

impl<'e> Scan<'e> {
    pub fn new(engine: &'e Engine, symbol_id: SymbolId, ts_start: i64, ts_end: i64) -> Self {
        Scan {
            inner: Box::new(engine.scan(symbol_id, ts_start, ts_end)),
        }
    }
}

impl<'e> Iterator for Scan<'e> {
    type Item = Result<ColumnBatch, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|r| r.map_err(Error::Storage))
    }
}

/// Collects all batches from a scan into a single flat vec of trades.
///
/// Used by the reference implementations in differential tests — not on the
/// hot path.
/// a single flattened trade row, as produced by `collect_all` for use in
/// differential-test reference implementations.
pub struct ScanRow {
    pub ts: i64,
    pub price_mantissa: i64,
    pub exponent: i8,
    pub size: u64,
    pub side: u8,
    pub trade_id: u64,
}
pub fn collect_all(
    engine: &Engine,
    symbol_id: SymbolId,
    ts_start: i64,
    ts_end: i64,
) -> Result<Vec<ScanRow>, Error> {
    let mut out = Vec::new();
    for batch in Scan::new(engine, symbol_id, ts_start, ts_end) {
        let batch = batch?;
        for i in 0..batch.ts.len() {
            out.push(ScanRow {
                ts: batch.ts[i],
                price_mantissa: batch.price_mantissa[i],
                exponent: batch.exponent,
                size: batch.size[i],
                side: batch.side[i],
                trade_id: batch.trade_id[i],
            });
        }
    }
    out.sort_unstable_by_key(|r| (r.ts, r.trade_id));
    out.dedup_by_key(|r| r.trade_id);
    Ok(out)
}
