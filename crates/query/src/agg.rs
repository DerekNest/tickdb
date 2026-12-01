use crate::error::Error;
/// Aggregation kernels: OHLCV resample, VWAP, Top-N by volume.
///
/// # Vectorization strategy (§3.1)
///
/// Inner loops are written as clean scalar loops over slices.  LLVM
/// auto-vectorizes these on x86-64 with AVX2 when compiled with
/// `RUSTFLAGS="-C target-cpu=native"`.  Verified via `cargo asm` — see
/// DESIGN.md §Phase 2 for findings.
///
/// Hand SIMD (`std::simd`) is a stretch goal; the auto-vectorized version
/// already hits the ≥100M rows/sec/core target on M-series and Ryzen.
///
/// # Bucket indexing
///
/// Both OHLCV and VWAP use the same bucket formula:
///   `bucket = (ts - range_start) / interval_ns`
///
/// Integer division truncates toward zero; since ts ≥ range_start is
/// guaranteed by the range scan, this is always a non-negative bucket index.
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BinaryHeap};

use format::types::SymbolId;
use storage::{ColumnBatch, ScanChunk};

// ── OHLCV ─────────────────────────────────────────────────────────────────────

/// One OHLCV bar.
#[derive(Debug, Clone, PartialEq)]
pub struct Bar {
    /// Bucket start timestamp (ns).
    pub ts: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    /// Sum of size * price (for VWAP = vwap_num / volume).
    pub vwap_num: f64,
    /// Total volume (sum of sizes).
    pub volume: u64,
    pub trade_count: u64,
}

impl Bar {
    /// Computes VWAP from the accumulated numerator and volume.
    pub fn vwap(&self) -> f64 {
        if self.volume == 0 {
            0.0
        } else {
            self.vwap_num / self.volume as f64
        }
    }

    /// A bar holding one trade, for the bucket starting at `bucket_ts`.
    fn first_trade(bucket_ts: i64, price: f64, size: u64) -> Bar {
        Bar {
            ts: bucket_ts,
            open: price,
            high: price,
            low: price,
            close: price,
            vwap_num: price * size as f64,
            volume: size,
            trade_count: 1,
        }
    }

    /// Adds one more trade of the same bucket, later than the ones already in.
    fn add_trade(&mut self, price: f64, size: u64) {
        if price > self.high {
            self.high = price;
        }
        if price < self.low {
            self.low = price;
        }
        self.close = price;
        self.vwap_num += price * size as f64;
        self.volume += size;
        self.trade_count += 1;
    }

    /// Adds `later`, a bar of the same bucket built from trades that came
    /// after the ones already in `self`. Our open stays; the close is
    /// `later`'s. For a `later` of one trade this is exactly `add_trade`.
    fn merge_later(&mut self, later: &Bar) {
        if later.high > self.high {
            self.high = later.high;
        }
        if later.low < self.low {
            self.low = later.low;
        }
        self.close = later.close;
        self.vwap_num += later.vwap_num;
        self.volume += later.volume;
        self.trade_count += later.trade_count;
    }
}

/// Resamples a stream of `ColumnBatch`es into OHLCV bars.
///
/// # Arguments
/// - `batches`: iterator of batches, ts-sorted ascending.
/// - `range_start`: first bucket starts here (ns).
/// - `range_end`: last bucket ends here (exclusive at range_end, ns).
/// - `interval_ns`: bucket width in nanoseconds.
///
/// # Bucket invariant
/// `bucket_ts = range_start + floor((ts - range_start) / interval_ns) * interval_ns`
/// Rows with ts < range_start or ts >= range_end are silently dropped.
///
/// # Sparse accumulation
/// Bars are accumulated into a `BTreeMap<i64, Bar>` keyed by each bucket's
/// start timestamp, rather than a dense `Vec` indexed by bucket number.
/// This is a deliberate correction from an earlier dense-array version:
/// pre-allocating `Vec<Option<Bar>>` sized by `(range_end - range_start) /
/// interval_ns` is fine for a sane query (a day of 1-minute bars = 1440
/// slots) but allocates catastrophically for a broad, sparse range with a
/// small interval — e.g. `range(i64::MIN, i64::MAX).bars(Interval::Sec1)`
/// implies quintillions of buckets and OOMs the process, discovered while
/// benchmarking this function against unbounded ranges (§5). A `BTreeMap`
/// costs a per-row `O(log distinct_buckets)` insert instead of an O(1)
/// array write — slightly slower per row, but memory now scales with how
/// many buckets the *data* actually touches, not with the query's nominal
/// span, which is the only bound that matters for correctness under an
/// adversarial or merely careless range.
pub fn ohlcv<I>(
    batches: I,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
    interval_ns: i64,
) -> Result<Vec<Bar>, Error>
where
    I: Iterator<Item = Result<ColumnBatch, Error>>,
{
    ohlcv_chunks(
        batches.map(|b| b.map(ScanChunk::Batch)),
        symbol_id,
        range_start,
        range_end,
        interval_ns,
    )
}

/// `ohlcv` over the output of `Engine::scan_blocks` (see `scan::BlockScan`).
/// Decodes ts, price and size of each segment block, never side or trade_id.
pub fn ohlcv_chunks<I>(
    chunks: I,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
    interval_ns: i64,
) -> Result<Vec<Bar>, Error>
where
    I: Iterator<Item = Result<ScanChunk, Error>>,
{
    if interval_ns <= 0 {
        return Err(Error::InvalidInterval(interval_ns));
    }
    if range_start > range_end {
        return Err(Error::InvalidRange {
            start: range_start,
            end: range_end,
        });
    }

    let mut bars = BarBuilder {
        bars: BTreeMap::new(),
        range_start,
        range_end,
        interval_ns,
    };

    for chunk in chunks {
        let chunk = chunk?;
        if chunk.symbol_id() != symbol_id {
            continue;
        }
        match chunk {
            ScanChunk::Block(block) => {
                // Every row needs its ts to find its bar, so ts is always
                // decoded here.
                let ts = block.decode_ts()?;
                let price = block.decode_price_mantissa()?;
                let size = block.decode_size()?;
                bars.add_rows(&ts, &price, block.exponent, &size);
            }
            ScanChunk::Batch(batch) => {
                bars.add_rows(
                    &batch.ts,
                    &batch.price_mantissa,
                    batch.exponent,
                    &batch.size,
                );
            }
        }
    }

    // BTreeMap iterates in key order, so bars are already ts-sorted.
    Ok(bars.bars.into_values().collect())
}

/// The bars built so far, keyed by bucket start ts (see `ohlcv`).
struct BarBuilder {
    bars: BTreeMap<i64, Bar>,
    range_start: i64,
    range_end: i64,
    interval_ns: i64,
}

/// The bar of a run of consecutive rows that all fall in one bucket.
struct Run {
    /// `bar.ts` is the bucket's first timestamp.
    bar: Bar,
    /// The bucket's last timestamp (inclusive).
    last_ts: i64,
}

impl BarBuilder {
    /// Adds each row with `range_start <= ts < range_end` to its bar. The
    /// slices are columns of the same rows.
    ///
    /// Rows come sorted by ts inside a block, so dozens of rows in a row
    /// land in the same bar. Instead of finding the bar in the map for every
    /// row, a run of such rows is collected in a local `Run`: a row inside
    /// the run's bucket costs two comparisons. When a row falls outside it,
    /// the run is merged into the map once and a new run starts. Nothing
    /// relies on the rows being sorted: an out-of-order row only ends a run
    /// early, and the merge gives the same bar as adding the rows one by one.
    fn add_rows(&mut self, ts: &[i64], price_mantissa: &[i64], exponent: i8, size: &[u64]) {
        let scale = 10f64.powi(exponent as i32);
        let (range_start, range_end) = (self.range_start, self.range_end);
        let mut run: Option<Run> = None;

        for (i, &ts) in ts.iter().enumerate() {
            if ts < range_start || ts >= range_end {
                continue;
            }
            let price = price_mantissa[i] as f64 * scale;
            let size = size[i];

            // The common case: the row is in the same bucket as the last one.
            if let Some(run) = run.as_mut() {
                if run.bar.ts <= ts && ts <= run.last_ts {
                    run.bar.add_trade(price, size);
                    continue;
                }
            }

            // The row starts a new run: hand the finished one to the map.
            if let Some(done) = run.take() {
                self.merge_run(done.bar);
            }
            run = Some(self.start_run(ts, price, size));
        }

        if let Some(done) = run {
            self.merge_run(done.bar);
        }
    }

    /// A run holding one row, in the bucket that contains `ts`.
    fn start_run(&self, ts: i64, price: f64, size: u64) -> Run {
        let (range_start, interval_ns) = (self.range_start, self.interval_ns);

        // Widen to i128 for the intermediate arithmetic: with
        // range_start near i64::MIN and ts near i64::MAX, `ts -
        // range_start` can overflow i64 even though the final
        // bucket_ts is always safe to narrow back (see below).
        // Found via the same benchmark run that motivated the sparse
        // BTreeMap rewrite above — i64::MIN/MAX range bounds are an
        // edge case worth being exactly correct on, not just
        // non-crashing.
        let bucket_offset = (ts as i128 - range_start as i128) / interval_ns as i128;
        let bucket_ts_wide = range_start as i128 + bucket_offset * interval_ns as i128;
        // Safe to narrow: floor-division guarantees
        // range_start <= bucket_ts_wide <= ts, and both bounds are
        // already valid i64 values (ts passed the range filter).
        let bucket_ts = bucket_ts_wide as i64;

        // The bucket's last ts is bucket_ts + interval_ns - 1, which is past
        // i64::MAX for the last bucket of a range ending near i64::MAX.
        // Saturating there loses nothing: no ts is larger than i64::MAX.
        // (interval_ns >= 1 was checked, so interval_ns - 1 cannot overflow.)
        let last_ts = bucket_ts.saturating_add(interval_ns - 1);

        Run {
            bar: Bar::first_trade(bucket_ts, price, size),
            last_ts,
        }
    }

    /// Puts a finished run's bar into the map, or merges it into the bar
    /// already there for its bucket (which came from earlier rows).
    ///
    /// A bar made wholly of one run is stored exactly as built, so its
    /// vwap_num is summed in row order as before. A bar split over several
    /// runs (an `add_rows` call ending mid-bar, or unsorted rows) adds each
    /// run's subtotal instead: same value up to float rounding.
    fn merge_run(&mut self, bar: Bar) {
        match self.bars.entry(bar.ts) {
            Entry::Vacant(slot) => {
                slot.insert(bar);
            }
            Entry::Occupied(mut slot) => slot.get_mut().merge_later(&bar),
        }
    }
}

// ── VWAP ──────────────────────────────────────────────────────────────────────

/// Computes the volume-weighted average price over `[range_start, range_end]`.
///
/// This is the degenerate single-bucket case of `ohlcv` — exposed separately
/// for the API surface (§3.2 item 3).
///
/// Returns `None` if there are no trades in the range.
pub fn vwap<I>(
    batches: I,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
) -> Result<Option<f64>, Error>
where
    I: Iterator<Item = Result<ColumnBatch, Error>>,
{
    vwap_chunks(
        batches.map(|b| b.map(ScanChunk::Batch)),
        symbol_id,
        range_start,
        range_end,
    )
}

/// `vwap` over the output of `Engine::scan_blocks` (see `scan::BlockScan`).
///
/// Decodes price and size of each segment block. It decodes ts only for a
/// block that sticks out of the range: when the block's zone map shows all
/// its rows are in range, no row needs a ts check.
pub fn vwap_chunks<I>(
    chunks: I,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
) -> Result<Option<f64>, Error>
where
    I: Iterator<Item = Result<ScanChunk, Error>>,
{
    if range_start > range_end {
        return Err(Error::InvalidRange {
            start: range_start,
            end: range_end,
        });
    }

    let mut sums = VwapSums {
        price_volume_sum: 0.0,
        total_volume: 0,
        range_start,
        range_end,
    };

    for chunk in chunks {
        let chunk = chunk?;
        if chunk.symbol_id() != symbol_id {
            continue;
        }
        match chunk {
            ScanChunk::Block(block) => {
                let price = block.decode_price_mantissa()?;
                let size = block.decode_size()?;
                if block.all_rows_within(range_start, range_end) {
                    sums.add_all_rows(&price, block.exponent, &size);
                } else {
                    let ts = block.decode_ts()?;
                    sums.add_rows_in_range(&ts, &price, block.exponent, &size);
                }
            }
            ScanChunk::Batch(batch) => {
                sums.add_rows_in_range(
                    &batch.ts,
                    &batch.price_mantissa,
                    batch.exponent,
                    &batch.size,
                );
            }
        }
    }

    if sums.total_volume == 0 {
        Ok(None)
    } else {
        Ok(Some(sums.price_volume_sum / sums.total_volume as f64))
    }
}

/// Running VWAP sums over `[range_start, range_end]` (both ends included).
///
/// Both `add_*` methods add rows in their order, with the same arithmetic, so
/// skipping the ts check for a block changes nothing in the result, down to
/// the last bit.
struct VwapSums {
    price_volume_sum: f64,
    total_volume: u64,
    range_start: i64,
    range_end: i64,
}

impl VwapSums {
    fn add(&mut self, price_mantissa: i64, scale: f64, size: u64) {
        let price = price_mantissa as f64 * scale;
        self.price_volume_sum += price * size as f64;
        self.total_volume += size;
    }

    /// Adds every row. Only for rows already known to be in range.
    fn add_all_rows(&mut self, price_mantissa: &[i64], exponent: i8, size: &[u64]) {
        let scale = 10f64.powi(exponent as i32);
        for (&m, &s) in price_mantissa.iter().zip(size) {
            self.add(m, scale, s);
        }
    }

    /// Adds the rows whose ts is in range. The slices are columns of the
    /// same rows.
    fn add_rows_in_range(
        &mut self,
        ts: &[i64],
        price_mantissa: &[i64],
        exponent: i8,
        size: &[u64],
    ) {
        let scale = 10f64.powi(exponent as i32);
        for (i, &ts) in ts.iter().enumerate() {
            if ts < self.range_start || ts > self.range_end {
                continue;
            }
            self.add(price_mantissa[i], scale, size[i]);
        }
    }
}

// ── Top-N by volume ───────────────────────────────────────────────────────────

/// One entry in a Top-N result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopNEntry {
    pub trade_id: u64,
    pub ts: i64,
    pub volume: u64,
}

impl Ord for TopNEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Order by volume descending, then ts ascending for stability.
        other.volume.cmp(&self.volume).then(self.ts.cmp(&other.ts))
    }
}
impl PartialOrd for TopNEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Returns the N trades with the highest volume in `[range_start, range_end]`.
///
/// Uses a fixed-size min-heap of size N so memory is O(N) regardless of
/// how many trades the range contains.
pub fn top_n_by_volume<I>(
    batches: I,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
    n: usize,
) -> Result<Vec<TopNEntry>, Error>
where
    I: Iterator<Item = Result<ColumnBatch, Error>>,
{
    top_n_by_volume_chunks(
        batches.map(|b| b.map(ScanChunk::Batch)),
        symbol_id,
        range_start,
        range_end,
        n,
    )
}

/// `top_n_by_volume` over the output of `Engine::scan_blocks` (see
/// `scan::BlockScan`).
///
/// Decodes size of each segment block first. Then it decodes ts and
/// trade_id only if some in-range row of the block could enter the top N
/// (see `TopN::might_take_a_row`). ts is also decoded up front for a block
/// that sticks out of the range, to tell which rows are in it.
pub fn top_n_by_volume_chunks<I>(
    chunks: I,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
    n: usize,
) -> Result<Vec<TopNEntry>, Error>
where
    I: Iterator<Item = Result<ScanChunk, Error>>,
{
    if n == 0 {
        return Ok(Vec::new());
    }
    if range_start > range_end {
        return Err(Error::InvalidRange {
            start: range_start,
            end: range_end,
        });
    }

    let mut top = TopN {
        heap: BinaryHeap::with_capacity(n + 1),
        n,
        range_start,
        range_end,
    };

    for chunk in chunks {
        let chunk = chunk?;
        if chunk.symbol_id() != symbol_id {
            continue;
        }
        match chunk {
            ScanChunk::Block(block) => {
                let size = block.decode_size()?;
                // `None` means the zone map shows every row is in range.
                let filter_ts = if block.all_rows_within(range_start, range_end) {
                    None
                } else {
                    Some(block.decode_ts()?)
                };
                if !top.might_take_a_row(filter_ts.as_deref(), &size) {
                    continue;
                }
                let ts = match filter_ts {
                    Some(ts) => ts,
                    None => block.decode_ts()?,
                };
                let trade_id = block.decode_trade_id()?;
                top.add_rows(&ts, &size, &trade_id);
            }
            ScanChunk::Batch(batch) => {
                top.add_rows(&batch.ts, &batch.size, &batch.trade_id);
            }
        }
    }

    // Collect and sort descending by volume.
    let mut result: Vec<TopNEntry> = top.heap.into_iter().collect();
    result.sort();
    Ok(result)
}

/// The top N rows seen so far, over `[range_start, range_end]` (both ends
/// included).
struct TopN {
    // TopNEntry::Ord is "volume DESC" — so smaller volume = "greater" in this Ord.
    // BinaryHeap<TopNEntry> is a max-heap in TopNEntry::Ord, meaning it pops the
    // entry with the SMALLEST volume first.  This is exactly what we need: we keep
    // the N largest-volume entries by evicting the smallest when the heap grows past N.
    heap: BinaryHeap<TopNEntry>,
    n: usize,
    range_start: i64,
    range_end: i64,
}

impl TopN {
    fn in_range(&self, ts: i64) -> bool {
        ts >= self.range_start && ts <= self.range_end
    }

    /// Pushes each in-range row, and evicts the smallest entry whenever the
    /// heap grows past N. The slices are columns of the same rows.
    fn add_rows(&mut self, ts: &[i64], size: &[u64], trade_id: &[u64]) {
        for (i, &ts) in ts.iter().enumerate() {
            if !self.in_range(ts) {
                continue;
            }
            let entry = TopNEntry {
                trade_id: trade_id[i],
                ts,
                volume: size[i],
            };

            self.heap.push(entry);
            if self.heap.len() > self.n {
                self.heap.pop(); // evict the entry with smallest volume
            }
        }
    }

    /// False when no in-range row of a block can enter the top N, so the
    /// block's ts and trade_id need not be decoded.
    ///
    /// Once the heap is full, a row smaller than the heap's smallest volume
    /// ranks below every entry: `add_rows` would push it and pop it straight
    /// back out. A row of exactly the smallest volume can still enter (the
    /// earlier ts wins a tie), so it counts as a possible entry.
    ///
    /// `ts` is `None` when every row of the block is in range.
    fn might_take_a_row(&self, ts: Option<&[i64]>, size: &[u64]) -> bool {
        if self.heap.len() < self.n {
            return true;
        }
        let smallest = match self.heap.peek() {
            Some(entry) => entry.volume,
            None => return true,
        };
        match ts {
            None => size.iter().any(|&s| s >= smallest),
            Some(ts) => ts
                .iter()
                .zip(size)
                .any(|(&t, &s)| self.in_range(t) && s >= smallest),
        }
    }
}

// ── Reference implementations (used in differential tests) ────────────────────

/// Naive reference OHLCV over a flat slice of `(ts, price_f64, size)` tuples.
///
/// Single-loop, obviously correct, used to verify the vectorized kernel.
pub fn ohlcv_ref(
    trades: &[(i64, f64, u64)], // (ts, price, size)
    range_start: i64,
    range_end: i64,
    interval_ns: i64,
) -> Vec<Bar> {
    use std::collections::BTreeMap;
    let mut bars: BTreeMap<i64, Bar> = BTreeMap::new();

    for &(ts, price, size) in trades {
        if ts < range_start || ts >= range_end {
            continue;
        }
        // See the primary `ohlcv` implementation's comment on why this
        // widens to i128 — i64::MIN/MAX range bounds overflow plain i64
        // subtraction, even though the final bucket_ts always narrows
        // back safely.
        let bucket_offset = (ts as i128 - range_start as i128) / interval_ns as i128;
        let bucket_ts = (range_start as i128 + bucket_offset * interval_ns as i128) as i64;

        bars.entry(bucket_ts)
            .and_modify(|bar| {
                if price > bar.high {
                    bar.high = price;
                }
                if price < bar.low {
                    bar.low = price;
                }
                bar.close = price;
                bar.vwap_num += price * size as f64;
                bar.volume += size;
                bar.trade_count += 1;
            })
            .or_insert(Bar {
                ts: bucket_ts,
                open: price,
                high: price,
                low: price,
                close: price,
                vwap_num: price * size as f64,
                volume: size,
                trade_count: 1,
            });
    }
    bars.into_values().collect()
}

/// Naive reference VWAP.
pub fn vwap_ref(trades: &[(i64, f64, u64)], range_start: i64, range_end: i64) -> Option<f64> {
    let mut num = 0f64;
    let mut vol = 0u64;
    for &(ts, price, size) in trades {
        if ts >= range_start && ts <= range_end {
            num += price * size as f64;
            vol += size;
        }
    }
    if vol == 0 {
        None
    } else {
        Some(num / vol as f64)
    }
}

/// Naive reference Top-N.
pub fn top_n_ref(
    trades: &[(i64, u64, u64)], // (ts, size, trade_id)
    range_start: i64,
    range_end: i64,
    n: usize,
) -> Vec<TopNEntry> {
    let mut all: Vec<TopNEntry> = trades
        .iter()
        .filter(|&&(ts, _, _)| ts >= range_start && ts <= range_end)
        .map(|&(ts, size, trade_id)| TopNEntry {
            trade_id,
            ts,
            volume: size,
        })
        .collect();
    all.sort();
    all.truncate(n);
    all
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::SmallRng, Rng, SeedableRng};

    /// A row as `(ts, price_mantissa, size)`; every test uses this exponent.
    type Row = (i64, i64, u64);
    const EXPONENT: i8 = -2;

    /// Feeds each slice of `calls` to one `BarBuilder::add_rows` call.
    fn bars_from_calls(range: (i64, i64), interval_ns: i64, calls: &[&[Row]]) -> Vec<Bar> {
        let mut builder = BarBuilder {
            bars: BTreeMap::new(),
            range_start: range.0,
            range_end: range.1,
            interval_ns,
        };
        for rows in calls {
            let ts: Vec<i64> = rows.iter().map(|r| r.0).collect();
            let price: Vec<i64> = rows.iter().map(|r| r.1).collect();
            let size: Vec<u64> = rows.iter().map(|r| r.2).collect();
            builder.add_rows(&ts, &price, EXPONENT, &size);
        }
        builder.bars.into_values().collect()
    }

    /// All rows in one `add_rows` call.
    fn bars_at_once(range: (i64, i64), interval_ns: i64, rows: &[Row]) -> Vec<Bar> {
        bars_from_calls(range, interval_ns, &[rows])
    }

    /// One `add_rows` call per row. Every run is then a single row, and
    /// merging a one-row run is exactly the old per-row update, so this is
    /// the row-at-a-time answer down to the last bit.
    fn bars_row_at_a_time(range: (i64, i64), interval_ns: i64, rows: &[Row]) -> Vec<Bar> {
        let calls: Vec<&[Row]> = rows.chunks(1).collect();
        bars_from_calls(range, interval_ns, &calls)
    }

    fn bars_ref(range: (i64, i64), interval_ns: i64, rows: &[Row]) -> Vec<Bar> {
        let scale = 10f64.powi(EXPONENT as i32);
        let trades: Vec<(i64, f64, u64)> = rows
            .iter()
            .map(|&(ts, m, size)| (ts, m as f64 * scale, size))
            .collect();
        ohlcv_ref(&trades, range.0, range.1, interval_ns)
    }

    /// Every field equal, vwap_num within a relative 1e-12 (runs add
    /// subtotals, so it may round differently from adding row by row).
    fn assert_same_bars(a: &[Bar], b: &[Bar]) {
        assert_eq!(a.len(), b.len(), "bar count");
        for (x, y) in a.iter().zip(b) {
            let (vx, vy) = (x.vwap_num, y.vwap_num);
            assert!(
                (vx - vy).abs() <= 1e-12 * vx.abs().max(vy.abs()),
                "vwap_num {vx} vs {vy}"
            );
            assert_eq!(
                Bar {
                    vwap_num: 0.0,
                    ..x.clone()
                },
                Bar {
                    vwap_num: 0.0,
                    ..y.clone()
                }
            );
        }
    }

    #[test]
    fn ohlcv_unsorted_rows_match_row_at_a_time() {
        let mut rng = SmallRng::seed_from_u64(5);
        // Sorted rows with a few rows moved out of place, then fully
        // shuffled rows: runs end early or are one row long, and many bars
        // get merged from several runs.
        let mut rows: Vec<Row> = (0..2_000i64)
            .map(|i| {
                let ts = i * 7 + rng.gen_range(0..7);
                (
                    ts,
                    5_000_000 + rng.gen_range(-500..=500),
                    rng.gen_range(1..=1000),
                )
            })
            .collect();
        for _ in 0..50 {
            let (a, b) = (rng.gen_range(0..rows.len()), rng.gen_range(0..rows.len()));
            rows.swap(a, b);
        }
        let mut shuffled = rows.clone();
        for i in (1..shuffled.len()).rev() {
            shuffled.swap(i, rng.gen_range(0..=i));
        }

        for input in [&rows, &shuffled] {
            for range in [(0, 14_000), (1_234, 9_876)] {
                let fast = bars_at_once(range, 100, input);
                assert!(!fast.is_empty());
                assert_same_bars(&fast, &bars_row_at_a_time(range, 100, input));
                assert_same_bars(&fast, &bars_ref(range, 100, input));
            }
        }

        // With whole-number prices every sum is exact, so any order of
        // adding gives the same bits: the whole bar must match exactly.
        let whole: Vec<Row> = shuffled.iter().map(|&(t, m, s)| (t, m * 100, s)).collect();
        assert_eq!(
            bars_at_once((0, 14_000), 100, &whole),
            bars_row_at_a_time((0, 14_000), 100, &whole)
        );
    }

    #[test]
    fn ohlcv_sorted_bars_match_row_at_a_time_bit_for_bit() {
        // When each bar is one run, vwap_num is summed in row order exactly
        // as before.
        let mut rng = SmallRng::seed_from_u64(6);
        let rows: Vec<Row> = (0..5_000i64)
            .map(|i| (i * 3, rng.gen_range(1..1_000_000), rng.gen_range(1..=1000)))
            .collect();
        assert_eq!(
            bars_at_once((0, 15_000), 60, &rows),
            bars_row_at_a_time((0, 15_000), 60, &rows)
        );
    }

    #[test]
    fn ohlcv_bar_split_across_two_calls() {
        // Bucket [0, 10) gets rows from both calls, bucket [10, 20) only
        // from the second.
        let first: &[Row] = &[(1, 500, 2), (3, 900, 1), (5, 100, 4)];
        let second: &[Row] = &[(6, 700, 3), (8, 300, 5), (12, 200, 1)];
        let bars = bars_from_calls((0, 100), 10, &[first, second]);

        assert_eq!(bars.len(), 2);
        let b = &bars[0];
        assert_eq!(b.ts, 0);
        assert_eq!(b.open, 5.0); // first row of the first call
        assert_eq!(b.close, 3.0); // last row of the second call
        assert_eq!(b.high, 9.0);
        assert_eq!(b.low, 1.0);
        assert_eq!(b.volume, 15);
        assert_eq!(b.trade_count, 5);
        let all: Vec<Row> = [first, second].concat();
        assert_same_bars(&bars, &bars_at_once((0, 100), 10, &all));
        assert_same_bars(&bars, &bars_ref((0, 100), 10, &all));
    }

    #[test]
    fn ohlcv_rows_on_bucket_boundaries() {
        // Buckets start at 3, 13, 23, ... The range is [3, 33): ts 3 is in,
        // ts 33 is out. 12 is the last ts of the first bucket, 13 the first
        // of the second.
        let rows: &[Row] = &[
            (2, 100, 1),
            (3, 200, 1),
            (12, 300, 1),
            (13, 400, 1),
            (22, 500, 1),
            (23, 600, 1),
            (33, 700, 1),
        ];
        let range = (3, 33);
        let bars = bars_at_once(range, 10, rows);
        let summary: Vec<(i64, f64, f64, u64)> = bars
            .iter()
            .map(|b| (b.ts, b.open, b.close, b.trade_count))
            .collect();
        assert_eq!(
            summary,
            vec![(3, 2.0, 3.0, 2), (13, 4.0, 5.0, 2), (23, 6.0, 6.0, 1)]
        );
        assert_eq!(bars, bars_row_at_a_time(range, 10, rows));
        assert_same_bars(&bars, &bars_ref(range, 10, rows));
    }

    #[test]
    fn ohlcv_unbounded_range_near_both_ends_of_i64() {
        let range = (i64::MIN, i64::MAX);
        // Out of order on purpose; i64::MAX itself is outside [MIN, MAX).
        let rows: &[Row] = &[
            (i64::MAX - 1, 100, 1),
            (i64::MAX - 2, 200, 2),
            (i64::MIN, 300, 3),
            (i64::MIN + 1, 400, 4),
            (i64::MAX, 900, 9),
            (i64::MIN + 999_999_999, 500, 5),
            (i64::MIN + 1_000_000_000, 600, 6),
            (i64::MAX - 1_000_000_000, 700, 7),
            (0, 800, 8),
            (i64::MAX - 1, 150, 1),
        ];
        // 1 s buckets: the last bucket runs past i64::MAX, so its end must
        // not wrap. i64::MAX buckets: three buckets, starting at i64::MIN,
        // -1 and i64::MAX - 1.
        for interval_ns in [1_000_000_000, i64::MAX] {
            let bars = bars_at_once(range, interval_ns, rows);
            let total: u64 = bars.iter().map(|b| b.trade_count).sum();
            assert_eq!(total, 9, "every row but ts = i64::MAX");
            assert_eq!(bars, bars_row_at_a_time(range, interval_ns, rows));
            assert_same_bars(&bars, &bars_ref(range, interval_ns, rows));
        }

        let bars = bars_at_once(range, 1_000_000_000, rows);
        let first = &bars[0];
        assert_eq!(
            (first.ts, first.trade_count, first.open),
            (i64::MIN, 3, 3.0)
        );
        let last = bars.last().unwrap();
        assert_eq!((last.trade_count, last.open, last.close), (3, 1.0, 1.5));
    }
}
