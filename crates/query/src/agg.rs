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
/// Hand SIMD (`std::simd`) is a stretch goal. The original target of 100M
/// rows/sec/core is not met: one thread does about 61–80M (docs/BENCHMARKS.md).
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
use std::sync::atomic::{AtomicU64, Ordering};

use format::types::SymbolId;
use storage::{ColumnBatch, ScanUnit};

use crate::parallel::map_in_order;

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
    /// Total volume (sum of sizes). A query that would return a sum over
    /// `u64::MAX` fails instead (see `finish_bars`).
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
        self.volume = self.volume.saturating_add(size);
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
        self.volume = self.volume.saturating_add(later.volume);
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
    let spec = BarSpec::new(range_start, range_end, interval_ns)?;
    let mut bars = BTreeMap::new();
    for batch in batches {
        let batch = batch?;
        if batch.symbol_id != symbol_id {
            continue;
        }
        let runs = spec.runs(
            &batch.ts,
            &batch.price_mantissa,
            batch.exponent,
            &batch.size,
        );
        merge_runs(&mut bars, runs);
    }
    finish_bars(bars)
}

/// The bars in time order, which is the map's order.
///
/// Volumes are added up with a limit of `u64::MAX`, so a bar with exactly that
/// much stands for a sum that did not fit. That is an error, because any
/// number in its place would be wrong.
fn finish_bars(bars: BTreeMap<i64, Bar>) -> Result<Vec<Bar>, Error> {
    match bars.values().find(|bar| bar.volume == u64::MAX) {
        Some(bar) => Err(Error::VolumeOverflow { bar_ts: bar.ts }),
        None => Ok(bars.into_values().collect()),
    }
}

/// `ohlcv` over the units of `Engine::scan_units`, on up to `threads`
/// threads. Decodes ts, price and size of each segment block, never side or
/// trade_id.
///
/// Each unit is turned into its list of runs (see `BarSpec::runs`) on its
/// own, possibly on another thread. The runs are then merged into the map
/// here, one unit after another in scan order, which is exactly the order a
/// single loop over the units would merge them in. So the bars are the same,
/// bit for bit, for every thread count.
pub fn ohlcv_units(
    units: &[ScanUnit<'_>],
    threads: usize,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
    interval_ns: i64,
) -> Result<Vec<Bar>, Error> {
    let spec = BarSpec::new(range_start, range_end, interval_ns)?;
    let per_unit = map_in_order(units, threads, |unit| spec.runs_of_unit(unit, symbol_id));

    let mut bars = BTreeMap::new();
    for runs in per_unit {
        // `?` stops at the first failed unit in scan order, so the error
        // returned does not depend on which thread failed first.
        merge_runs(&mut bars, runs?);
    }
    finish_bars(bars)
}

/// What an OHLCV query asks for: the range `[range_start, range_end)` and
/// the bar width.
#[derive(Clone, Copy)]
struct BarSpec {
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

impl BarSpec {
    fn new(range_start: i64, range_end: i64, interval_ns: i64) -> Result<BarSpec, Error> {
        if interval_ns <= 0 {
            return Err(Error::InvalidInterval(interval_ns));
        }
        if range_start > range_end {
            return Err(Error::InvalidRange {
                start: range_start,
                end: range_end,
            });
        }
        Ok(BarSpec {
            range_start,
            range_end,
            interval_ns,
        })
    }

    /// The runs of one scan unit, in row order (empty for another symbol).
    fn runs_of_unit(&self, unit: &ScanUnit<'_>, symbol_id: SymbolId) -> Result<Vec<Bar>, Error> {
        if unit.symbol_id() != symbol_id {
            return Ok(Vec::new());
        }
        match unit {
            ScanUnit::Block { reader, meta } => {
                let block = reader.read_block(meta)?;
                // Every row needs its ts to find its bar, so ts is always
                // decoded here.
                let ts = block.decode_ts()?;
                let price = block.decode_price_mantissa()?;
                let size = block.decode_size()?;
                Ok(self.runs(&ts, &price, block.exponent, &size))
            }
            ScanUnit::Batch(batch) => Ok(self.runs(
                &batch.ts,
                &batch.price_mantissa,
                batch.exponent,
                &batch.size,
            )),
            ScanUnit::Overlap(_) => {
                let mut runs = Vec::new();
                for batch in unit.batches()? {
                    runs.extend(self.runs(
                        &batch.ts,
                        &batch.price_mantissa,
                        batch.exponent,
                        &batch.size,
                    ));
                }
                Ok(runs)
            }
        }
    }

    /// Groups the rows with `range_start <= ts < range_end` into runs and
    /// returns each run's bar, in row order. The slices are columns of the
    /// same rows. Merging the returned bars into the map in this order
    /// (`merge_runs`) adds every row to its bar.
    ///
    /// Rows come sorted by ts inside a block, so dozens of rows in a row
    /// land in the same bar. Instead of finding the bar in the map for every
    /// row, a run of such rows is collected in a local `Run`: a row inside
    /// the run's bucket costs two comparisons. When a row falls outside it,
    /// the run is finished and a new run starts. Nothing relies on the rows
    /// being sorted: an out-of-order row only ends a run early, and merging
    /// the runs gives the same bar as adding the rows one by one.
    fn runs(&self, ts: &[i64], price_mantissa: &[i64], exponent: i8, size: &[u64]) -> Vec<Bar> {
        let scale = 10f64.powi(exponent as i32);
        let (range_start, range_end) = (self.range_start, self.range_end);
        let mut finished = Vec::new();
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

            // The row starts a new run: put the finished one on the list.
            if let Some(done) = run.take() {
                finished.push(done.bar);
            }
            run = Some(self.start_run(ts, price, size));
        }

        if let Some(done) = run {
            finished.push(done.bar);
        }
        finished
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
}

/// Puts each finished run's bar into the map (keyed by bucket start ts), or
/// merges it into the bar already there for its bucket (which came from
/// earlier rows). `runs` must be in row order.
///
/// A bar made wholly of one run is stored exactly as built, so its
/// vwap_num is summed in row order. A bar split over several runs (a block
/// ending mid-bar, or unsorted rows) adds each run's subtotal instead: same
/// value up to float rounding.
fn merge_runs(bars: &mut BTreeMap<i64, Bar>, runs: Vec<Bar>) {
    for bar in runs {
        match bars.entry(bar.ts) {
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
    check_range(range_start, range_end)?;
    let mut sums = VwapSums::new(range_start, range_end);
    for batch in batches {
        let batch = batch?;
        if batch.symbol_id != symbol_id {
            continue;
        }
        sums.add_rows_in_range(
            &batch.ts,
            &batch.price_mantissa,
            batch.exponent,
            &batch.size,
        );
    }
    Ok(sums.vwap())
}

/// `vwap` over the units of `Engine::scan_units`, on up to `threads` threads.
///
/// Decodes price and size of each segment block. It decodes ts only for a
/// block that sticks out of the range: when the block's zone map shows all
/// its rows are in range, no row needs a ts check.
///
/// Each unit gets its own sums, added row by row; then the units' sums are
/// added here in scan order. The result is the same, bit for bit, for every
/// thread count. It can differ in the last digits from one running sum over
/// all rows (`vwap`), because floating-point addition is grouped differently.
pub fn vwap_units(
    units: &[ScanUnit<'_>],
    threads: usize,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
) -> Result<Option<f64>, Error> {
    check_range(range_start, range_end)?;
    let per_unit = map_in_order(units, threads, |unit| {
        vwap_sums_of_unit(unit, symbol_id, range_start, range_end)
    });

    let mut total = VwapSums::new(range_start, range_end);
    for sums in per_unit {
        // The first failed unit in scan order decides the error.
        let sums = sums?;
        total.price_volume_sum += sums.price_volume_sum;
        total.total_volume += sums.total_volume;
    }
    Ok(total.vwap())
}

/// The VWAP sums of one scan unit's rows (zero for another symbol).
fn vwap_sums_of_unit(
    unit: &ScanUnit<'_>,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
) -> Result<VwapSums, Error> {
    let mut sums = VwapSums::new(range_start, range_end);
    if unit.symbol_id() != symbol_id {
        return Ok(sums);
    }
    match unit {
        ScanUnit::Block { reader, meta } => {
            let block = reader.read_block(meta)?;
            let price = block.decode_price_mantissa()?;
            let size = block.decode_size()?;
            if block.all_rows_within(range_start, range_end) {
                sums.add_all_rows(&price, block.exponent, &size);
            } else {
                let ts = block.decode_ts()?;
                sums.add_rows_in_range(&ts, &price, block.exponent, &size);
            }
        }
        ScanUnit::Batch(batch) => sums.add_rows_in_range(
            &batch.ts,
            &batch.price_mantissa,
            batch.exponent,
            &batch.size,
        ),
        ScanUnit::Overlap(_) => {
            for batch in unit.batches()? {
                sums.add_rows_in_range(
                    &batch.ts,
                    &batch.price_mantissa,
                    batch.exponent,
                    &batch.size,
                );
            }
        }
    }
    Ok(sums)
}

fn check_range(range_start: i64, range_end: i64) -> Result<(), Error> {
    if range_start > range_end {
        return Err(Error::InvalidRange {
            start: range_start,
            end: range_end,
        });
    }
    Ok(())
}

/// Running VWAP sums over `[range_start, range_end]` (both ends included).
///
/// Both `add_*` methods add rows in their order, with the same arithmetic, so
/// skipping the ts check for a block changes nothing in the result, down to
/// the last bit.
struct VwapSums {
    price_volume_sum: f64,
    total_volume: u128,
    range_start: i64,
    range_end: i64,
}

impl VwapSums {
    fn new(range_start: i64, range_end: i64) -> VwapSums {
        VwapSums {
            price_volume_sum: 0.0,
            total_volume: 0,
            range_start,
            range_end,
        }
    }

    /// `None` when no volume was added.
    fn vwap(&self) -> Option<f64> {
        if self.total_volume == 0 {
            None
        } else {
            Some(self.price_volume_sum / self.total_volume as f64)
        }
    }

    fn add(&mut self, price_mantissa: i64, scale: f64, size: u64) {
        let price = price_mantissa as f64 * scale;
        self.price_volume_sum += price * size as f64;
        self.total_volume += u128::from(size);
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
    if n == 0 {
        return Ok(Vec::new());
    }
    check_range(range_start, range_end)?;
    let mut top = TopN::new(n, range_start, range_end);
    for batch in batches {
        let batch = batch?;
        if batch.symbol_id != symbol_id {
            continue;
        }
        top.add_rows(&batch.ts, &batch.size, &batch.trade_id);
    }
    Ok(top.into_sorted())
}

/// `top_n_by_volume` over the units of `Engine::scan_units`, on up to
/// `threads` threads.
///
/// Each unit finds its own top N, possibly on another thread; then all
/// units' candidates are fed, in scan order, through the same top-N rule.
/// Every row of the answer is in its own unit's top N, so nothing is lost.
///
/// # Skipping blocks without a winner
///
/// Decoding ts and trade_id is most of the cost of a block, and most blocks
/// hold no row of the answer. The threads share one number, `bound`: the
/// largest "N-th largest in-range volume inside one unit" seen so far. It
/// only grows. Some unit already has N in-range rows at or above it, so the
/// answer's N-th place is at or above it too, and a row strictly below it
/// cannot be in the answer. A thread therefore skips a block (decodes only
/// its size column, and ts if the block sticks out of the range) when none
/// of its in-range rows reaches `bound`. A row equal to `bound` is kept: it
/// can still win a tie on volume with an earlier ts.
///
/// # Why the answer does not depend on thread timing
///
/// Which blocks get skipped depends on how fast each thread got there, but
/// the merge does not see the difference:
///   - A unit that is not skipped returns its top N computed from its own
///     rows alone, the same on every run.
///   - Once all threads are done, `bound` holds the same value on every run:
///     the largest N-th place volume of any unit. (A skipped unit's rows
///     were all below the value that skipped it, so its N-th place is below
///     the final value and could not have raised it.)
///   - The merge keeps only candidates at or above that final value. A
///     skipped unit would have had no such candidate, for the same reason.
///
/// So the merge sees exactly the same candidates, in the same order, every
/// time and at every thread count, and returns the same top N.
///
/// One thing does depend on timing: a block whose ts or trade_id column is
/// malformed although the block passed its CRC check reports an error only
/// if it is not skipped.
pub fn top_n_by_volume_units(
    units: &[ScanUnit<'_>],
    threads: usize,
    symbol_id: SymbolId,
    range_start: i64,
    range_end: i64,
    n: usize,
) -> Result<Vec<TopNEntry>, Error> {
    if n == 0 {
        return Ok(Vec::new());
    }
    check_range(range_start, range_end)?;

    let bound = AtomicU64::new(0);
    let per_unit = map_in_order(units, threads, |unit| {
        top_n_of_unit(unit, symbol_id, n, range_start, range_end, &bound)
    });
    // Every thread has finished, so this is the final value.
    let bound = bound.into_inner();

    let mut top = TopN::new(n, range_start, range_end);
    for candidates in per_unit {
        // The first failed unit in scan order decides the error.
        for entry in candidates? {
            if entry.volume >= bound {
                top.offer(entry);
            }
        }
    }
    Ok(top.into_sorted())
}

/// One unit's own top N, sorted (empty for another symbol, or when the
/// block is skipped: see `top_n_by_volume_units`). Raises `bound` to the
/// unit's N-th place volume when the unit has N in-range rows.
fn top_n_of_unit(
    unit: &ScanUnit<'_>,
    symbol_id: SymbolId,
    n: usize,
    range_start: i64,
    range_end: i64,
    bound: &AtomicU64,
) -> Result<Vec<TopNEntry>, Error> {
    if unit.symbol_id() != symbol_id {
        return Ok(Vec::new());
    }
    let mut top = TopN::new(n, range_start, range_end);
    match unit {
        ScanUnit::Block { reader, meta } => {
            let block = reader.read_block(meta)?;
            let size = block.decode_size()?;
            // `None` means the zone map shows every row is in range.
            let filter_ts = if block.all_rows_within(range_start, range_end) {
                None
            } else {
                Some(block.decode_ts()?)
            };
            // Relaxed is enough: any value another thread stored is a valid
            // bound, and a stale (smaller) one only skips less.
            let floor = bound.load(Ordering::Relaxed);
            if !top.any_row_reaches(filter_ts.as_deref(), &size, floor) {
                return Ok(Vec::new());
            }
            let ts = match filter_ts {
                Some(ts) => ts,
                None => block.decode_ts()?,
            };
            let trade_id = block.decode_trade_id()?;
            top.add_rows(&ts, &size, &trade_id);
        }
        ScanUnit::Batch(batch) => top.add_rows(&batch.ts, &batch.size, &batch.trade_id),
        ScanUnit::Overlap(_) => {
            for batch in unit.batches()? {
                top.add_rows(&batch.ts, &batch.size, &batch.trade_id);
            }
        }
    }
    if let Some(last) = top.last_place() {
        bound.fetch_max(last.volume, Ordering::Relaxed);
    }
    Ok(top.into_sorted())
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
    fn new(n: usize, range_start: i64, range_end: i64) -> TopN {
        TopN {
            heap: BinaryHeap::with_capacity(n + 1),
            n,
            range_start,
            range_end,
        }
    }

    /// The entries, best first.
    fn into_sorted(self) -> Vec<TopNEntry> {
        let mut result: Vec<TopNEntry> = self.heap.into_iter().collect();
        result.sort();
        result
    }

    fn in_range(&self, ts: i64) -> bool {
        ts >= self.range_start && ts <= self.range_end
    }

    /// The entry in N-th place, which is the next to be evicted. `None`
    /// while the heap holds fewer than N entries (every row gets in then).
    fn last_place(&self) -> Option<&TopNEntry> {
        if self.heap.len() < self.n {
            None
        } else {
            self.heap.peek()
        }
    }

    /// The smallest volume that can still enter the top N: the last place's
    /// volume, or 0 (every volume) while the heap is not full.
    fn smallest_volume(&self) -> u64 {
        self.last_place().map_or(0, |entry| entry.volume)
    }

    /// Adds each in-range row that enters the top N (see `offer`). The
    /// slices are columns of the same rows.
    ///
    /// Most rows have a volume below the last place's, so the loop checks
    /// that first with one comparison against a local copy of it.
    fn add_rows(&mut self, ts: &[i64], size: &[u64], trade_id: &[u64]) {
        let mut smallest_volume = self.smallest_volume();

        for (i, &volume) in size.iter().enumerate() {
            if volume < smallest_volume {
                continue;
            }
            let ts = ts[i];
            if !self.in_range(ts) {
                continue;
            }
            self.offer(TopNEntry {
                trade_id: trade_id[i],
                ts,
                volume,
            });
            smallest_volume = self.smallest_volume();
        }
    }

    /// Adds `entry` if it enters the top N, evicting the last place to make
    /// room.
    ///
    /// The plain way is to push every row and then pop the heap's greatest
    /// entry (the worst rank: smallest volume, then latest ts). Once the
    /// heap is full, that push and pop leave the heap as it was exactly when
    /// the popped entry is the row itself, so such a row is skipped without
    /// touching the heap. With `last` the last place, the row is popped
    /// when it ranks after `last`:
    ///   - its volume is smaller than `last.volume`, or
    ///   - its volume is equal and its ts is later than `last.ts`.
    ///
    /// When (volume, ts) are equal too, the two rank the same and the plain
    /// way's choice depends on the heap's internals; here the row is
    /// skipped, so the entry already in the top N keeps its place. (Which of
    /// two such equal entries already inside the heap is evicted later, and
    /// their order in the result, still depend on the heap.) For distinct
    /// (volume, ts) pairs the result is the same as the plain way's.
    fn offer(&mut self, entry: TopNEntry) {
        if let Some(last) = self.last_place() {
            let ranks_after_last =
                entry.volume < last.volume || (entry.volume == last.volume && entry.ts >= last.ts);
            if ranks_after_last {
                return;
            }
        }
        self.heap.push(entry);
        if self.heap.len() > self.n {
            self.heap.pop(); // evicts the old last place
        }
    }

    /// True when some in-range row of a block has a volume of at least
    /// `floor`. Looks at volumes only, so a block can be judged before its
    /// trade_id (and, if all its rows are in range, its ts) is decoded.
    ///
    /// `ts` is `None` when every row of the block is in range.
    fn any_row_reaches(&self, ts: Option<&[i64]>, size: &[u64], floor: u64) -> bool {
        match ts {
            None => size.iter().any(|&s| s >= floor),
            Some(ts) => ts
                .iter()
                .zip(size)
                .any(|(&t, &s)| self.in_range(t) && s >= floor),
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

    /// Turns each slice of `calls` into runs with one `BarSpec::runs` call,
    /// merging them into one map.
    fn bars_from_calls(range: (i64, i64), interval_ns: i64, calls: &[&[Row]]) -> Vec<Bar> {
        let spec = BarSpec::new(range.0, range.1, interval_ns).unwrap();
        let mut bars = BTreeMap::new();
        for rows in calls {
            let ts: Vec<i64> = rows.iter().map(|r| r.0).collect();
            let price: Vec<i64> = rows.iter().map(|r| r.1).collect();
            let size: Vec<u64> = rows.iter().map(|r| r.2).collect();
            merge_runs(&mut bars, spec.runs(&ts, &price, EXPONENT, &size));
        }
        bars.into_values().collect()
    }

    /// All rows in one `runs` call.
    fn bars_at_once(range: (i64, i64), interval_ns: i64, rows: &[Row]) -> Vec<Bar> {
        bars_from_calls(range, interval_ns, &[rows])
    }

    /// One `runs` call per row. Every run is then a single row, and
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

    // ── Top N ────────────────────────────────────────────────────────────────

    /// A row as `(ts, size, trade_id)`.
    type SizeRow = (i64, u64, u64);

    fn new_top_n(n: usize, range: (i64, i64)) -> TopN {
        TopN::new(n, range.0, range.1)
    }

    /// Feeds `rows` to `TopN::add_rows` in blocks of `block_rows`, checking
    /// before each block that `any_row_reaches` the last place's volume
    /// whenever `add_rows` then changes the heap.
    fn top_n_in_blocks(
        n: usize,
        range: (i64, i64),
        rows: &[SizeRow],
        block_rows: usize,
    ) -> Vec<TopNEntry> {
        let mut top = new_top_n(n, range);
        for block in rows.chunks(block_rows) {
            let ts: Vec<i64> = block.iter().map(|r| r.0).collect();
            let size: Vec<u64> = block.iter().map(|r| r.1).collect();
            let trade_id: Vec<u64> = block.iter().map(|r| r.2).collect();
            let floor = top.smallest_volume();
            let might = top.any_row_reaches(Some(&ts), &size, floor);
            if ts.iter().all(|&t| top.in_range(t)) {
                assert_eq!(might, top.any_row_reaches(None, &size, floor));
            }
            let before = top.heap.clone().into_sorted_vec();
            top.add_rows(&ts, &size, &trade_id);
            if top.heap.clone().into_sorted_vec() != before {
                assert!(might, "skipped a block that had a row to take");
            }
        }
        top.into_sorted()
    }

    /// The previous `add_rows`: push every in-range row, pop the greatest.
    fn top_n_push_then_pop(n: usize, range: (i64, i64), rows: &[SizeRow]) -> Vec<TopNEntry> {
        let mut heap = BinaryHeap::new();
        for &(ts, volume, trade_id) in rows {
            if ts < range.0 || ts > range.1 {
                continue;
            }
            heap.push(TopNEntry {
                trade_id,
                ts,
                volume,
            });
            if heap.len() > n {
                heap.pop();
            }
        }
        let mut result: Vec<TopNEntry> = heap.into_iter().collect();
        result.sort();
        result
    }

    fn top_n_ref_rows(n: usize, range: (i64, i64), rows: &[SizeRow]) -> Vec<TopNEntry> {
        top_n_ref(rows, range.0, range.1, n)
    }

    #[test]
    fn top_n_tied_volumes_distinct_ts() {
        let mut rng = SmallRng::seed_from_u64(7);
        // Sizes 1..=4 over shuffled, distinct timestamps: thousands of rows
        // tie with the last place on volume, and later rows often have an
        // earlier ts, so they must enter by ts alone.
        let mut rows: Vec<SizeRow> = (0..3_000u64)
            .map(|i| (i as i64 * 3, rng.gen_range(1..=4), i))
            .collect();
        for i in (1..rows.len()).rev() {
            rows.swap(i, rng.gen_range(0..=i));
        }
        let sorted_desc: Vec<SizeRow> = {
            let mut r = rows.clone();
            r.sort_by_key(|row| std::cmp::Reverse(row.0));
            r
        };

        for input in [&rows, &sorted_desc] {
            for range in [(i64::MIN, i64::MAX), (1_000, 7_000)] {
                for n in [1, 2, 10, 100, 5_000] {
                    let expected = top_n_ref_rows(n, range, input);
                    assert_eq!(top_n_push_then_pop(n, range, input), expected);
                    for block_rows in [7, 64, 10_000] {
                        assert_eq!(
                            top_n_in_blocks(n, range, input, block_rows),
                            expected,
                            "n={n} range={range:?} block_rows={block_rows}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn top_n_exact_duplicates_keep_the_first_seen() {
        // Rows 2 and 3 tie on (volume, ts) and differ only in trade_id.
        let rows: &[SizeRow] = &[(1, 5, 1), (2, 3, 2), (2, 3, 3), (4, 1, 4)];
        let all = (i64::MIN, i64::MAX);

        // n = 2: row 3 equals the last place (row 2) and is skipped, so
        // the row seen first stays.
        let top2 = top_n_in_blocks(2, all, rows, 64);
        let ids: Vec<u64> = top2.iter().map(|e| e.trade_id).collect();
        assert_eq!(ids, vec![1, 2]);

        // n = 1: the single entry is the largest volume.
        let top1 = top_n_in_blocks(1, all, rows, 64);
        assert_eq!(
            top1,
            vec![TopNEntry {
                trade_id: 1,
                ts: 1,
                volume: 5
            }]
        );

        // n larger than the number of rows: every row, duplicates included.
        let top10 = top_n_in_blocks(10, all, rows, 64);
        let pairs: Vec<(u64, i64)> = top10.iter().map(|e| (e.volume, e.ts)).collect();
        assert_eq!(pairs, vec![(5, 1), (3, 2), (3, 2), (1, 4)]);
        let mut ids: Vec<u64> = top10.iter().map(|e| e.trade_id).collect();
        ids.sort();
        assert_eq!(ids, vec![1, 2, 3, 4]);

        // Many duplicates, with and without ties on volume alone: the
        // (volume, ts) pairs of the result always match the reference.
        let mut rng = SmallRng::seed_from_u64(8);
        let dup_rows: Vec<SizeRow> = (0..2_000u64)
            .map(|i| (rng.gen_range(0..50), rng.gen_range(1..=3), i))
            .collect();
        for n in [1, 3, 10, 2_500] {
            for block_rows in [7, 100] {
                let pairs = |entries: Vec<TopNEntry>| -> Vec<(u64, i64)> {
                    entries.iter().map(|e| (e.volume, e.ts)).collect()
                };
                assert_eq!(
                    pairs(top_n_in_blocks(n, all, &dup_rows, block_rows)),
                    pairs(top_n_ref_rows(n, all, &dup_rows)),
                    "n={n} block_rows={block_rows}"
                );
            }
        }
    }
}
