/// In-memory trade buffer — the "hot" layer above the WAL.
///
/// # Design
///
/// Ingest appends to per-symbol `Vec<Trade>` buckets without sorting.
/// Sorting and deduplication happen only at flush time, keeping the ingest
/// hot path allocation-free beyond the initial push.
///
/// # Flush contract
///
/// `sort` puts the trades of each symbol in `(ts, trade_id)` order, each
/// `(ts, trade_id)` once. This is the canonical ordering contract for segment
/// files. A flush empties the memtable only after the segment is registered,
/// so a flush that fails loses nothing.
///
/// # Size accounting
///
/// `byte_size` tracks an approximate byte footprint using the WAL wire size
/// (38 bytes/trade) so the caller can trigger a flush when the budget is
/// exceeded (§2.3: 256 MiB).
use std::collections::BTreeMap;

use format::types::{SymbolId, Trade};

/// Approximate memory cost per trade (matches WAL wire size).
const BYTES_PER_TRADE: usize = 38;

pub struct Memtable {
    /// Per-symbol unsorted trade buffers.
    buckets: BTreeMap<SymbolId, Vec<Trade>>,
    /// Running approximate byte count for flush-trigger decisions.
    byte_size: usize,
}

impl Memtable {
    pub fn new() -> Self {
        Memtable {
            buckets: BTreeMap::new(),
            byte_size: 0,
        }
    }

    /// Appends a batch of trades into the per-symbol buckets.
    /// Trades may arrive in any order; sorting is deferred to flush.
    pub fn insert(&mut self, trades: &[Trade]) {
        for trade in trades {
            self.buckets
                .entry(trade.symbol)
                .or_default()
                .push(trade.clone());
            self.byte_size += BYTES_PER_TRADE;
        }
    }

    /// Approximate memory footprint in bytes.
    pub fn byte_size(&self) -> usize {
        self.byte_size
    }

    pub fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    /// Returns the set of symbol ids currently buffered.
    pub fn symbol_ids(&self) -> impl Iterator<Item = SymbolId> + '_ {
        self.buckets.keys().copied()
    }

    /// Sorts every bucket by `(ts, trade_id)` and drops repeated trades. Both
    /// parts of the key count: a source that starts its ids again, every day
    /// for example, uses the same id for different trades.
    pub fn sort(&mut self) {
        for trades in self.buckets.values_mut() {
            trades.sort_unstable_by_key(|t| (t.ts, t.trade_id));
            trades.dedup_by_key(|t| (t.ts, t.trade_id));
        }
        let rows: usize = self.buckets.values().map(Vec::len).sum();
        self.byte_size = rows * BYTES_PER_TRADE;
    }

    /// Every symbol with its trades, in ascending order of symbol id.
    pub fn iter(&self) -> impl Iterator<Item = (SymbolId, &[Trade])> {
        self.buckets.iter().map(|(&id, trades)| (id, &trades[..]))
    }

    pub fn clear(&mut self) {
        *self = Self::new();
    }

    /// Returns a read-only iterator over all trades for `symbol_id`.
    /// Used by the engine's scan path to avoid cloning the bucket for sorting.
    pub fn iter_symbol(&self, symbol_id: SymbolId) -> impl Iterator<Item = &Trade> {
        self.buckets
            .get(&symbol_id)
            .map(|v| v.iter())
            .into_iter()
            .flatten()
    }
}

impl Default for Memtable {
    fn default() -> Self {
        Self::new()
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use format::dz::Decimal64;
    use format::types::Side;

    fn make_trade(symbol: SymbolId, ts: i64, trade_id: u64) -> Trade {
        Trade {
            symbol,
            ts,
            price: Decimal64 {
                mantissa: 100,
                exponent: -2,
            },
            size: 1,
            side: Side::Buy,
            trade_id,
        }
    }

    /// What a flush would write.
    fn sorted(trades: &[Trade]) -> Vec<(SymbolId, Vec<(i64, u64)>)> {
        let mut m = Memtable::new();
        m.insert(trades);
        assert_eq!(m.byte_size(), trades.len() * BYTES_PER_TRADE);
        m.sort();
        let key = |t: &Trade| (t.ts, t.trade_id);
        let all: Vec<_> = m
            .iter()
            .map(|(id, trades)| (id, trades.iter().map(key).collect::<Vec<_>>()))
            .collect();
        let rows: usize = all.iter().map(|(_, trades)| trades.len()).sum();
        assert_eq!(m.byte_size(), rows * BYTES_PER_TRADE);
        m.clear();
        assert!(m.is_empty());
        assert_eq!(m.byte_size(), 0);
        all
    }

    #[test]
    fn sorts_each_symbol_by_ts_and_then_by_trade_id() {
        let trades = [
            make_trade(2, 300, 1),
            make_trade(1, 300, 9),
            make_trade(1, 100, 7),
            make_trade(1, 300, 2),
        ];
        let want = [(1, vec![(100, 7), (300, 2), (300, 9)]), (2, vec![(300, 1)])];
        assert_eq!(sorted(&trades), want);
        assert_eq!(sorted(&[]), []);
    }

    #[test]
    fn drops_a_repeated_trade_but_not_a_reused_trade_id() {
        let trades = [
            make_trade(1, 100, 42),
            make_trade(1, 200, 42),
            make_trade(1, 100, 42),
        ];
        assert_eq!(sorted(&trades), [(1, vec![(100, 42), (200, 42)])]);
    }
}
