/// Differential tests (§3.4).
///
/// Every operator's output equals a naive `Vec<Trade>` reference
/// implementation on randomly generated data.  This is the correctness
/// story stated in the README.
///
/// The test strategy:
///   1. Generate random trades using `rand::SmallRng` seeded deterministically.
///   2. Ingest into a real `Engine` (in-memory, no flush so it's fast).
///   3. Run the optimised operator (scan + kernel).
///   4. Run the naive reference over the same raw Vec.
///   5. Assert exact equality (or float equality within epsilon for prices).
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use rand::{rngs::SmallRng, Rng, SeedableRng};

use format::dz::Decimal64;
use format::segment::{SegmentReader, BLOCK_ROWS};
use format::types::{Side, SymbolId, Trade};
use query::agg::{ohlcv, ohlcv_ref, top_n_ref, vwap_ref, Bar};
use query::asof::{asof_join, asof_join_ref, FlatTrade};
use query::builder::{Db, Interval};
use query::scan::Scan;
use storage::{Engine, FsyncPolicy};

static DIR_CTR: AtomicU64 = AtomicU64::new(0);

// ── Helpers ───────────────────────────────────────────────────────────────────

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let n = DIR_CTR.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!("tickdb_diff_test_{n}"));
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Generates `n` random trades for `symbol_id` with ts in [base_ts, base_ts + n * step].
fn gen_trades(
    rng: &mut SmallRng,
    symbol_id: SymbolId,
    n: usize,
    base_ts: i64,
    step: i64,
) -> Vec<Trade> {
    gen_trades_max_size(rng, symbol_id, n, base_ts, step, 1000)
}

/// Same as `gen_trades`, with sizes drawn from `1..=max_size`. A small
/// `max_size` makes many trades share a size, which exercises top-N ties.
/// Timestamps strictly increase, so every trade has its own timestamp.
fn gen_trades_max_size(
    rng: &mut SmallRng,
    symbol_id: SymbolId,
    n: usize,
    base_ts: i64,
    step: i64,
    max_size: u64,
) -> Vec<Trade> {
    let mut trades = Vec::with_capacity(n);
    let mut ts = base_ts;
    for i in 0..n {
        ts += rng.gen_range(1..=step * 2); // jitter around step
        trades.push(Trade {
            symbol: symbol_id,
            ts,
            price: Decimal64 {
                mantissa: 5_000_000 + rng.gen_range(-50i64..=50),
                exponent: -2,
            },
            size: rng.gen_range(1u64..=max_size),
            side: if rng.gen_bool(0.5) {
                Side::Buy
            } else {
                Side::Sell
            },
            trade_id: i as u64,
        });
    }
    trades.sort_by_key(|t| (t.ts, t.trade_id));
    trades
}

fn open_engine(dir: &TempDir) -> Engine {
    Engine::open(dir.path(), FsyncPolicy::Never).unwrap()
}

const EPSILON: f64 = 1e-6;

fn approx_eq(a: f64, b: f64) -> bool {
    if a == b {
        return true;
    }
    (a - b).abs() / a.abs().max(b.abs()).max(1.0) < EPSILON
}

// ── OHLCV differential tests ──────────────────────────────────────────────────

/// Runs OHLCV on `n_trades` ingested trades and compares with the reference.
fn diff_ohlcv(seed: u64, n_trades: usize, interval_ns: i64) {
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let sym = engine.intern_symbol("DIFF_SYM").unwrap();

    let mut rng = SmallRng::seed_from_u64(seed);
    let base_ts = 1_705_276_800_000_000_000i64;
    let step = interval_ns / 10; // ~10 trades per bucket on average
    let trades = gen_trades(&mut rng, sym, n_trades, base_ts, step);

    engine.ingest(&trades).unwrap();

    let range_start = base_ts;
    let range_end = trades.last().map(|t| t.ts + 1).unwrap_or(base_ts + 1);

    // Optimised path.
    let db = Db::new(&engine);
    let fast_bars = db
        .scan("DIFF_SYM")
        .range(range_start, range_end)
        .bars(Interval::Custom(interval_ns))
        .collect()
        .unwrap();

    // Reference path: flat Vec of (ts, price_f64, size).
    let ref_input: Vec<(i64, f64, u64)> = trades
        .iter()
        .map(|t| (t.ts, t.price.mantissa as f64 * 0.01, t.size))
        .collect();
    let ref_bars = ohlcv_ref(&ref_input, range_start, range_end, interval_ns);

    assert_bars_match(&fast_bars, &ref_bars, &format!("seed={seed} n={n_trades}"));
}

/// Asserts that `fast` bars equal the reference bars (prices within EPSILON).
fn assert_bars_match(fast_bars: &[Bar], ref_bars: &[Bar], ctx: &str) {
    assert_eq!(fast_bars.len(), ref_bars.len(), "{ctx}: bar count mismatch");

    for (i, (f, r)) in fast_bars.iter().zip(ref_bars.iter()).enumerate() {
        assert_eq!(f.ts, r.ts, "{ctx} bar[{i}] ts mismatch");
        assert!(
            approx_eq(f.open, r.open),
            "{ctx} bar[{i}] open  {:.4} ≠ {:.4}",
            f.open,
            r.open
        );
        assert!(
            approx_eq(f.high, r.high),
            "{ctx} bar[{i}] high  {:.4} ≠ {:.4}",
            f.high,
            r.high
        );
        assert!(
            approx_eq(f.low, r.low),
            "{ctx} bar[{i}] low   {:.4} ≠ {:.4}",
            f.low,
            r.low
        );
        assert!(
            approx_eq(f.close, r.close),
            "{ctx} bar[{i}] close {:.4} ≠ {:.4}",
            f.close,
            r.close
        );
        assert_eq!(f.volume, r.volume, "{ctx} bar[{i}] volume");
        assert_eq!(f.trade_count, r.trade_count, "{ctx} bar[{i}] trade_count");
        assert!(
            approx_eq(f.vwap(), r.vwap()),
            "{ctx} bar[{i}] vwap {:.4} ≠ {:.4}",
            f.vwap(),
            r.vwap()
        );
    }
}

#[test]
fn ohlcv_differential_50_seeds() {
    for seed in 0..50 {
        diff_ohlcv(seed, 1000, 60_000_000_000); // 1-min bars, 1000 trades
    }
}

#[test]
fn ohlcv_differential_large() {
    diff_ohlcv(99, 10_000, 60_000_000_000);
}

#[test]
fn ohlcv_single_bucket() {
    // Degenerate case: entire range fits in one bucket.
    diff_ohlcv(7, 500, 3_600_000_000_000); // 1-hour bucket
}

#[test]
fn ohlcv_empty_range_returns_empty() {
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let _sym = engine.intern_symbol("EMPTY").unwrap();
    let db = Db::new(&engine);
    let bars = db
        .scan("EMPTY")
        .range(0, 1000)
        .bars(Interval::Min1)
        .collect()
        .unwrap();
    assert!(bars.is_empty());
}

// ── VWAP differential tests ───────────────────────────────────────────────────

fn diff_vwap(seed: u64, n_trades: usize) {
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let sym = engine.intern_symbol("VWAP_SYM").unwrap();

    let mut rng = SmallRng::seed_from_u64(seed);
    let base_ts = 1_705_276_800_000_000_000i64;
    let trades = gen_trades(&mut rng, sym, n_trades, base_ts, 100_000);

    engine.ingest(&trades).unwrap();

    let ts_start = base_ts;
    let ts_end = trades.last().map(|t| t.ts).unwrap_or(base_ts);

    let fast = Db::new(&engine)
        .scan("VWAP_SYM")
        .range(ts_start, ts_end)
        .vwap()
        .unwrap();

    let ref_input: Vec<(i64, f64, u64)> = trades
        .iter()
        .map(|t| (t.ts, t.price.mantissa as f64 * 0.01, t.size))
        .collect();
    let slow = vwap_ref(&ref_input, ts_start, ts_end);

    match (fast, slow) {
        (Some(f), Some(s)) => assert!(approx_eq(f, s), "seed={seed} vwap {f:.6} ≠ {s:.6}"),
        (None, None) => {}
        (f, s) => panic!("seed={seed} vwap mismatch: {f:?} vs {s:?}"),
    }
}

#[test]
fn vwap_differential_50_seeds() {
    for seed in 0..50 {
        diff_vwap(seed, 500);
    }
}

#[test]
fn vwap_empty_returns_none() {
    let dir = TempDir::new();
    let engine = open_engine(&dir);
    let _ = engine.intern_symbol_ro("NODATA"); // ensure symbol doesn't exist
                                               // scan on unknown symbol returns empty → vwap = None
    let dir2 = TempDir::new();
    let mut e2 = open_engine(&dir2);
    let _sym = e2.intern_symbol("NODATA").unwrap();
    let db = Db::new(&e2);
    let v = db.scan("NODATA").range(0, 1000).vwap().unwrap();
    assert!(v.is_none());
}

// ── Top-N differential tests ──────────────────────────────────────────────────

fn diff_top_n(seed: u64, n_trades: usize, top_n: usize) {
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let sym = engine.intern_symbol("TOPN").unwrap();

    let mut rng = SmallRng::seed_from_u64(seed);
    let base_ts = 1_705_276_800_000_000_000i64;
    let trades = gen_trades(&mut rng, sym, n_trades, base_ts, 100_000);

    engine.ingest(&trades).unwrap();

    let ts_start = base_ts;
    let ts_end = trades.last().map(|t| t.ts).unwrap_or(base_ts);

    let fast = Db::new(&engine)
        .scan("TOPN")
        .range(ts_start, ts_end)
        .top_n(top_n)
        .unwrap();

    let ref_input: Vec<(i64, u64, u64)> =
        trades.iter().map(|t| (t.ts, t.size, t.trade_id)).collect();
    let slow = top_n_ref(&ref_input, ts_start, ts_end, top_n);

    assert_eq!(fast.len(), slow.len(), "seed={seed} top_n count");
    for (i, (f, s)) in fast.iter().zip(slow.iter()).enumerate() {
        assert_eq!(f.volume, s.volume, "seed={seed} top_n[{i}] volume");
        assert_eq!(f.trade_id, s.trade_id, "seed={seed} top_n[{i}] trade_id");
    }
}

#[test]
fn top_n_differential_50_seeds() {
    for seed in 0..50 {
        diff_top_n(seed, 500, 10);
    }
}

#[test]
fn top_n_fewer_than_n_trades() {
    // When there are fewer trades than N, return all of them.
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let sym = engine.intern_symbol("SMALL").unwrap();
    let mut rng = SmallRng::seed_from_u64(0);
    let trades = gen_trades(&mut rng, sym, 5, 0, 100_000);
    engine.ingest(&trades).unwrap();
    let result = Db::new(&engine)
        .scan("SMALL")
        .range(0, i64::MAX)
        .top_n(100)
        .unwrap();
    assert_eq!(result.len(), 5);
}

// ── As-of join differential tests ─────────────────────────────────────────────

fn diff_asof(seed: u64, n_left: usize, n_right: usize, tolerance_ns: i64) {
    let mut rng = SmallRng::seed_from_u64(seed);
    let base_ts = 1_705_276_800_000_000_000i64;

    let mut make_flat = |n: usize, step: i64| -> Vec<FlatTrade> {
        let mut ts = base_ts;
        (0..n)
            .map(|i| {
                ts += rng.gen_range(1..=step * 2);
                FlatTrade {
                    ts,
                    price: 50000.0 + rng.gen_range(-10.0..10.0),
                    size: 1,
                    trade_id: i as u64,
                }
            })
            .collect()
    };

    let left = make_flat(n_left, 100_000);
    let right = make_flat(n_right, 150_000);

    // Ensure both are ts-sorted (gen_trades already sorts).
    let mut left_s = left.clone();
    left_s.sort_by_key(|r| r.ts);
    let mut right_s = right.clone();
    right_s.sort_by_key(|r| r.ts);

    let fast = asof_join(&left_s, &right_s, tolerance_ns);
    let slow = asof_join_ref(&left_s, &right_s, tolerance_ns);

    assert_eq!(fast.len(), slow.len(), "seed={seed} asof row count");
    for (i, (f, s)) in fast.iter().zip(slow.iter()).enumerate() {
        assert_eq!(f.right_ts, s.right_ts, "seed={seed} asof[{i}] right_ts");
        assert_eq!(
            f.right_trade_id, s.right_trade_id,
            "seed={seed} asof[{i}] right_trade_id"
        );
        assert_eq!(f.lag_ns, s.lag_ns, "seed={seed} asof[{i}] lag");
    }
}

#[test]
fn asof_differential_50_seeds() {
    for seed in 0..50 {
        diff_asof(seed, 200, 300, 500_000_000); // 500ms tolerance
    }
}

#[test]
fn asof_zero_tolerance_exact_only() {
    diff_asof(42, 100, 100, 0);
}

#[test]
fn asof_infinite_tolerance_always_matches() {
    // With infinite tolerance, every left row with any prior right row matches.
    let base = 1_000_000_000i64;
    let left: Vec<FlatTrade> = (10..20)
        .map(|i| FlatTrade {
            ts: base + i * 100,
            price: 1.0,
            size: 1,
            trade_id: i as u64,
        })
        .collect();
    let right: Vec<FlatTrade> = (0..10)
        .map(|i| FlatTrade {
            ts: base + i * 100,
            price: 1.0,
            size: 1,
            trade_id: 100 + i as u64,
        })
        .collect();

    let result = asof_join(&left, &right, i64::MAX);
    for row in &result {
        assert!(row.right_ts.is_some(), "expected match for all left rows");
    }
}

// ── Robustness: broad/unbounded ranges must not attempt a catastrophic allocation ──
//
// Found via the benchmark suite (§5): querying `.range(i64::MIN, i64::MAX)`
// with a small interval used to try to pre-allocate a bucket array sized
// by `(range_end - range_start) / interval_ns` — quintillions of slots,
// aborting the process with an allocation failure. `ohlcv`/`ohlcv_ref`
// were rewritten to accumulate into a sparse BTreeMap keyed by bucket
// timestamp instead, so memory scales with the data, not the query's
// nominal span. This test is the regression guard for that fix.

#[test]
fn ohlcv_unbounded_range_does_not_allocate_catastrophically() {
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let sym = engine.intern_symbol("HUGE_RANGE").unwrap();

    let mut rng = SmallRng::seed_from_u64(1);
    let base_ts = 1_705_276_800_000_000_000i64;
    let trades = gen_trades(&mut rng, sym, 500, base_ts, 100_000);
    engine.ingest(&trades).unwrap();

    // The exact case that used to crash: effectively "unbounded" range
    // with a small (1-second) interval.
    let db = Db::new(&engine);
    let bars = db
        .scan("HUGE_RANGE")
        .range(i64::MIN, i64::MAX)
        .bars(Interval::Sec1)
        .collect()
        .unwrap();

    // Only buckets touched by actual data should exist — nowhere near the
    // (i64::MAX - i64::MIN) / 1s buckets the old dense-array version would
    // have tried to allocate.
    assert!(
        bars.len() <= 500,
        "expected at most one bucket per trade, got {}",
        bars.len()
    );
    assert!(!bars.is_empty());

    // And it must still agree with the naive reference on this pathological range.
    let ref_input: Vec<(i64, f64, u64)> = trades
        .iter()
        .map(|t| (t.ts, t.price.mantissa as f64 * 0.01, t.size))
        .collect();
    let ref_bars = ohlcv_ref(&ref_input, i64::MIN, i64::MAX, 1_000_000_000);
    assert_eq!(bars.len(), ref_bars.len());
}

#[test]
fn ohlcv_sparse_data_over_huge_interval_span() {
    // A different flavor of the same class of bug: a huge interval (years)
    // over a huge range, which the old dense array would ALSO have
    // struggled with if interval were small relative to range — here we
    // instead confirm sparse accumulation handles a wide relative span
    // (many buckets nominally possible, very few actually populated)
    // without issue, and that results are correct, not just non-crashing.
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let sym = engine.intern_symbol("SPARSE").unwrap();

    let mut rng = SmallRng::seed_from_u64(2);
    let base_ts = 1_705_276_800_000_000_000i64;
    // Trades spread across a wide span with large gaps.
    let trades = gen_trades(
        &mut rng,
        sym,
        20,
        base_ts,
        30 * 24 * 3600 * 1_000_000_000i64 / 20,
    );
    engine.ingest(&trades).unwrap();

    let db = Db::new(&engine);
    let bars = db
        .scan("SPARSE")
        .range(i64::MIN, i64::MAX)
        .bars(Interval::Min1) // fine-grained bucket over a month-wide span
        .collect()
        .unwrap();

    assert!(
        bars.len() <= 20,
        "at most one bucket per trade for widely-spaced data"
    );
    let total_trade_count: u64 = bars.iter().map(|b| b.trade_count).sum();
    assert_eq!(
        total_trade_count, 20,
        "every trade must be accounted for exactly once"
    );
}

// ── Segment-path differential tests ───────────────────────────────────────────
//
// Every test above ingests into the memtable and never flushes, so none of
// them reads a segment block. The tests below flush 150,000 rows (more than
// two 65,536-row blocks), so the queries decompress and decode real blocks.
// Each kernel is checked against its naive reference on ranges whose ends
// fall strictly inside a block, exactly on a block's first or last
// timestamp, across block boundaries, and outside all data.
//
// Every query runs at 1, 2, 3 and 8 threads, and the result at each thread
// count must be exactly (bit for bit) the 1-thread result. The 1-thread
// result of OHLCV must also equal, bit for bit, the full-decode path
// (`Engine::scan` + the batch kernel). VWAP's must equal the sum of
// per-block subtotals in scan order, computed here from `Engine::scan`, so a
// change in summation order would show up. Top-N needs no such check: with
// every ts unique, its reference answer is fully determined and compared
// exactly.
//
// Each kernel and layout is its own test so they run in parallel.

const SEG_SYMBOL: &str = "SEG";
const SEG_ROWS: usize = 150_000;
const SEG_INTERVAL_NS: i64 = 60_000_000_000; // 1-minute bars

/// The thread counts every segment-path query runs at. 1 runs inline.
const THREADS: [usize; 4] = [1, 2, 3, 8];

/// How a fixture splits its trades between segment files and the memtable.
#[derive(Clone, Copy, Debug)]
enum Layout {
    /// All rows flushed into one segment (three blocks).
    OneSegment,
    /// Rows 0..70,000 in segment 1 (two blocks), 70,000..120,000 in
    /// segment 2 (one block), and the rest still in the memtable.
    TwoSegmentsAndMemtable,
    /// Late data: rows 75,000.. flushed first (segment 1), rows 0..75,000
    /// flushed second (segment 2), so the scan meets newer trades before
    /// older ones.
    OutOfOrderSegments,
}

struct SegFixture {
    _dir: TempDir,
    engine: Engine,
    /// The SEG symbol's trades, sorted by ts, every ts unique.
    trades: Vec<Trade>,
    /// `(first_ts, last_ts)` of every segment block of SEG and of the
    /// memtable part (if any), sorted by ts.
    pieces: Vec<(i64, i64)>,
    /// Reference inputs: `(ts, price, size)` and `(ts, size, trade_id)`.
    price_rows: Vec<(i64, f64, u64)>,
    size_rows: Vec<(i64, u64, u64)>,
}

fn seg_fixture(layout: Layout, max_size: u64, seed: u64) -> SegFixture {
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    // Interned before and after SEG, so SEG's blocks sit between other
    // symbols' blocks in the first segment and the scan must skip both.
    let before = engine.intern_symbol("BEFORE").unwrap();
    let sym = engine.intern_symbol(SEG_SYMBOL).unwrap();
    let after = engine.intern_symbol("AFTER").unwrap();

    let mut rng = SmallRng::seed_from_u64(seed);
    let base_ts = 1_705_276_800_000_000_000i64;
    let mut trades = gen_trades_max_size(&mut rng, sym, SEG_ROWS, base_ts, 100_000, max_size);
    // A few very large trades, so top-N has blocks with and without a
    // winner: 14 trades of 5x the max size in the first block (more than
    // top 10), one of 6x near the end (a later block that does hold the
    // winner), and none in rows 65,536..131,071.
    for i in (0..BLOCK_ROWS).step_by(5_000) {
        trades[i].size = 5 * max_size;
    }
    trades[140_000].size = 6 * max_size;

    let before_trades = gen_trades(&mut rng, before, 3_000, base_ts, 5_000_000);
    let after_trades = gen_trades(&mut rng, after, 3_000, base_ts, 5_000_000);
    engine.ingest(&before_trades).unwrap();
    engine.ingest(&after_trades).unwrap();

    // Rows `start..end` of each pair are flushed into their own segment, in
    // this order; rows after the last flushed one stay in the memtable.
    let flushed: &[(usize, usize)] = match layout {
        Layout::OneSegment => &[(0, SEG_ROWS)],
        Layout::TwoSegmentsAndMemtable => &[(0, 70_000), (70_000, 120_000)],
        Layout::OutOfOrderSegments => &[(75_000, SEG_ROWS), (0, 75_000)],
    };
    let mut pieces = Vec::new();
    let mut flushed_end = 0;
    for &(start, end) in flushed {
        flushed_end = flushed_end.max(end);
        let piece = &trades[start..end];
        engine.ingest(piece).unwrap();
        engine.flush().unwrap();
        // Flush keeps the (ts, trade_id) order and cuts it into blocks of
        // BLOCK_ROWS rows, so the blocks are these chunks.
        for block in piece.chunks(BLOCK_ROWS) {
            pieces.push((block[0].ts, block[block.len() - 1].ts));
        }
    }
    if flushed_end < SEG_ROWS {
        let rest = &trades[flushed_end..];
        engine.ingest(rest).unwrap();
        pieces.push((rest[0].ts, rest[rest.len() - 1].ts));
    }
    pieces.sort();

    let price_rows = trades
        .iter()
        .map(|t| (t.ts, t.price.mantissa as f64 * 0.01, t.size))
        .collect();
    let size_rows = trades.iter().map(|t| (t.ts, t.size, t.trade_id)).collect();
    SegFixture {
        _dir: dir,
        engine,
        trades,
        pieces,
        price_rows,
        size_rows,
    }
}

/// The query ranges (inclusive `[start, end]` as passed to `.range()`).
fn seg_ranges(f: &SegFixture) -> Vec<(i64, i64)> {
    let ts = |i: usize| f.trades[i].ts;
    let first = ts(0);
    let last = ts(SEG_ROWS - 1);

    let mut ranges = vec![
        (i64::MIN, i64::MAX),
        // Starts on the first row and ends on the last row of the data.
        (first, last),
        // Outside all data.
        (i64::MIN, first - 1),
        (last + 1, i64::MAX),
        (0, 1_000),
        // Both ends strictly inside different blocks.
        (ts(30_000) + 1, ts(100_000) - 1),
        (ts(1_000), ts(140_000)),
        // Whole blocks before, and whole blocks after, a block's edge.
        (i64::MIN, f.pieces[1].0),
        (f.pieces[1].1, i64::MAX),
        (f.pieces[1].0, i64::MAX),
    ];

    // Inside one block but between two trades: the block's zone map overlaps
    // the range, yet no row matches.
    let gap = (40_000..SEG_ROWS - 1)
        .find(|&i| ts(i + 1) - ts(i) >= 3)
        .expect("some gap of at least 3 ns");
    ranges.push((ts(gap) + 1, ts(gap + 1) - 1));

    for &(p_first, p_last) in &f.pieces {
        ranges.push((p_first, p_last)); // exactly one block
        ranges.push((p_first, p_first)); // its first row only
        ranges.push((p_last, p_last)); // its last row only
        ranges.push((p_first + 1, p_last - 1)); // ends strictly inside it
    }
    for pair in f.pieces.windows(2) {
        // Last row of one block and first row of the next.
        ranges.push((pair[0].1, pair[1].0));
        // Strictly between two blocks (no rows), when the gap allows it.
        if pair[1].0 - pair[0].1 >= 2 {
            ranges.push((pair[0].1 + 1, pair[1].0 - 1));
        }
    }
    ranges
}

fn seg_symbol_id(f: &SegFixture) -> SymbolId {
    f.engine.intern_symbol_ro(SEG_SYMBOL).unwrap()
}

/// VWAP exactly as the query computes it: per block (or memtable batch) a
/// subtotal added row by row, then the subtotals added in scan order.
fn vwap_of_block_subtotals(engine: &Engine, sym: SymbolId, start: i64, end: i64) -> Option<f64> {
    let (mut num, mut volume) = (0f64, 0u64);
    for batch in Scan::new(engine, sym, start, end) {
        let batch = batch.unwrap();
        let scale = 10f64.powi(batch.exponent as i32);
        let (mut block_num, mut block_volume) = (0f64, 0u64);
        for i in 0..batch.ts.len() {
            if batch.ts[i] >= start && batch.ts[i] <= end {
                let price = batch.price_mantissa[i] as f64 * scale;
                block_num += price * batch.size[i] as f64;
                block_volume += batch.size[i];
            }
        }
        num += block_num;
        volume += block_volume;
    }
    (volume > 0).then(|| num / volume as f64)
}

/// VWAP is inclusive on both ends.
fn check_seg_vwap(f: &SegFixture) {
    let sym = seg_symbol_id(f);
    for (ts_start, ts_end) in seg_ranges(f) {
        let ctx = format!("range [{ts_start}, {ts_end}]");
        let run = |threads: usize| {
            Db::new(&f.engine)
                .with_threads(threads)
                .scan(SEG_SYMBOL)
                .range(ts_start, ts_end)
                .vwap()
                .unwrap()
        };
        let one = run(1);
        match (one, vwap_ref(&f.price_rows, ts_start, ts_end)) {
            (Some(a), Some(b)) => assert!(approx_eq(a, b), "{ctx} vwap {a} ≠ {b}"),
            (None, None) => {}
            (a, b) => panic!("{ctx} vwap mismatch: {a:?} vs {b:?}"),
        }
        let subtotals = vwap_of_block_subtotals(&f.engine, sym, ts_start, ts_end);
        assert_eq!(
            one.map(f64::to_bits),
            subtotals.map(f64::to_bits),
            "{ctx} vwap differs from the sum of block subtotals"
        );
        for threads in THREADS {
            assert_eq!(
                run(threads).map(f64::to_bits),
                one.map(f64::to_bits),
                "{ctx} vwap at {threads} threads differs from 1 thread"
            );
        }
    }
}

/// Top-N is inclusive on both ends; ties on volume go to the earlier ts.
fn check_seg_top_n(f: &SegFixture) {
    for (ts_start, ts_end) in seg_ranges(f) {
        let ctx = format!("range [{ts_start}, {ts_end}]");
        let expected = top_n_ref(&f.size_rows, ts_start, ts_end, 100);
        for n in [0usize, 1, 10, 100] {
            for threads in THREADS {
                let fast = Db::new(&f.engine)
                    .with_threads(threads)
                    .scan(SEG_SYMBOL)
                    .range(ts_start, ts_end)
                    .top_n(n)
                    .unwrap();
                // The reference answer is fully determined (every ts is
                // unique), so equal to it means equal to the 1-thread result.
                assert_eq!(
                    fast,
                    &expected[..n.min(expected.len())],
                    "{ctx} top_n({n}) at {threads} threads"
                );
            }
        }
    }
}

/// Every field of every bar, floats as their bits.
fn bar_bits(bars: &[Bar]) -> Vec<[u64; 8]> {
    bars.iter()
        .map(|b| {
            [
                b.ts as u64,
                b.open.to_bits(),
                b.high.to_bits(),
                b.low.to_bits(),
                b.close.to_bits(),
                b.vwap_num.to_bits(),
                b.volume,
                b.trade_count,
            ]
        })
        .collect()
}

/// OHLCV excludes rows with ts >= the range end.
fn check_seg_ohlcv(f: &SegFixture) {
    let sym = seg_symbol_id(f);
    for (ts_start, ts_end) in seg_ranges(f) {
        let ctx = format!("range [{ts_start}, {ts_end}]");
        let run = |threads: usize| {
            Db::new(&f.engine)
                .with_threads(threads)
                .scan(SEG_SYMBOL)
                .range(ts_start, ts_end)
                .bars(Interval::Custom(SEG_INTERVAL_NS))
                .collect()
                .unwrap()
        };
        let one = run(1);
        let slow = ohlcv_ref(&f.price_rows, ts_start, ts_end, SEG_INTERVAL_NS);
        assert_bars_match(&one, &slow, &ctx);
        let full_decode = ohlcv(
            Scan::new(&f.engine, sym, ts_start, ts_end),
            sym,
            ts_start,
            ts_end,
            SEG_INTERVAL_NS,
        )
        .unwrap();
        assert_eq!(
            bar_bits(&one),
            bar_bits(&full_decode),
            "{ctx} ohlcv differs from full decode"
        );
        for threads in THREADS {
            assert_eq!(
                bar_bits(&run(threads)),
                bar_bits(&one),
                "{ctx} ohlcv at {threads} threads differs from 1 thread"
            );
        }
    }
}

#[test]
fn segment_vwap_one_segment() {
    let f = seg_fixture(Layout::OneSegment, 1000, 11);
    assert_eq!(f.pieces.len(), 3, "150,000 rows should make three blocks");
    check_seg_vwap(&f);
}

#[test]
fn segment_vwap_segments_and_memtable() {
    let f = seg_fixture(Layout::TwoSegmentsAndMemtable, 1000, 12);
    assert_eq!(f.pieces.len(), 4, "three blocks plus the memtable part");
    check_seg_vwap(&f);
}

#[test]
fn segment_top_n_one_segment() {
    let f = seg_fixture(Layout::OneSegment, 1000, 11);
    check_seg_top_n(&f);
}

#[test]
fn segment_top_n_segments_and_memtable() {
    let f = seg_fixture(Layout::TwoSegmentsAndMemtable, 1000, 12);
    check_seg_top_n(&f);
}

#[test]
fn segment_top_n_heavy_ties() {
    // Sizes 1..=3 (plus the large trades): tens of thousands of trades tie
    // on size, and the order among them is decided by ts alone.
    let f = seg_fixture(Layout::TwoSegmentsAndMemtable, 3, 13);
    check_seg_top_n(&f);
}

#[test]
fn segment_top_n_out_of_order_segments() {
    // Sizes 1..=3, and the older trades are read after the newer ones. A
    // block can then hold a row whose size only equals the smallest volume
    // in the top N, yet enters it because its ts is earlier.
    let f = seg_fixture(Layout::OutOfOrderSegments, 3, 14);
    check_seg_top_n(&f);
}

#[test]
fn segment_vwap_out_of_order_segments() {
    let f = seg_fixture(Layout::OutOfOrderSegments, 1000, 14);
    check_seg_vwap(&f);
}

#[test]
fn segment_ohlcv_one_segment() {
    let f = seg_fixture(Layout::OneSegment, 1000, 11);
    check_seg_ohlcv(&f);
}

#[test]
fn segment_ohlcv_segments_and_memtable() {
    let f = seg_fixture(Layout::TwoSegmentsAndMemtable, 1000, 12);
    check_seg_ohlcv(&f);
}

// ── Many small blocks: top-N's shared bound, and failing blocks ───────────────
//
// 30 scan units: 29 segments of one 1,000-row block each, then 1,000 rows
// left in the memtable. Small blocks keep these tests fast while giving the
// threads many units to share out.

const MANY_SYMBOL: &str = "MANY";
const MANY_UNITS: usize = 30;
const MANY_UNIT_ROWS: usize = 1_000;
/// The winners' volume; ordinary trades are at most 50.
const WIN: u64 = 9_000;

struct ManyFixture {
    dir: TempDir,
    engine: Engine,
    trades: Vec<Trade>,
}

/// Unit `u` holds trades `u * 1,000 .. (u + 1) * 1,000`.
fn many_blocks_fixture() -> ManyFixture {
    let dir = TempDir::new();
    let mut engine = open_engine(&dir);
    let sym = engine.intern_symbol(MANY_SYMBOL).unwrap();
    let mut rng = SmallRng::seed_from_u64(21);
    let base_ts = 1_705_276_800_000_000_000i64;
    let rows = MANY_UNITS * MANY_UNIT_ROWS;
    let mut trades = gen_trades_max_size(&mut rng, sym, rows, base_ts, 100_000, 50);

    let row = |unit: usize, offset: usize| unit * MANY_UNIT_ROWS + offset;
    // An early block with 5 winners: on its own it sets the bound to WIN
    // for N <= 5.
    for offset in [100, 200, 300, 400, 500] {
        trades[row(1, offset)].size = WIN;
    }
    // A late block with 12 winners: for N = 10 it alone sets the bound to
    // WIN, yet only one of its winners makes the top 10, because ...
    for offset in (100..=650).step_by(50) {
        trades[row(25, offset)].size = WIN;
    }
    // ... these single winners tie with it on volume and have earlier ts.
    // A block holding only a row equal to the bound must not be skipped.
    for unit in [4, 9, 13, 22] {
        trades[row(unit, 700)].size = WIN;
    }
    // One more in the memtable, later than all the others.
    trades[row(29, 10)].size = WIN;
    // A second tier, for N past the 22 winners.
    for (unit, offset) in [(2, 5), (17, 5), (26, 5), (26, 6)] {
        trades[row(unit, offset)].size = 8_000;
    }

    for unit in trades.chunks(MANY_UNIT_ROWS).take(MANY_UNITS - 1) {
        engine.ingest(unit).unwrap();
        engine.flush().unwrap();
    }
    engine
        .ingest(trades.chunks(MANY_UNIT_ROWS).last().unwrap())
        .unwrap();
    ManyFixture {
        dir,
        engine,
        trades,
    }
}

#[test]
fn top_n_shared_bound_is_timing_independent() {
    let f = many_blocks_fixture();
    let ts = |unit: usize, offset: usize| f.trades[unit * MANY_UNIT_ROWS + offset].ts;
    let size_rows: Vec<(i64, u64, u64)> = f
        .trades
        .iter()
        .map(|t| (t.ts, t.size, t.trade_id))
        .collect();
    let ranges = [
        (i64::MIN, i64::MAX),
        // Cuts through both winner blocks: two of the early block's winners
        // and five of the late block's are outside it.
        (ts(1, 250), ts(25, 400)),
    ];

    for (start, end) in ranges {
        for n in [1, 3, 5, 10, 20, 25] {
            let expected = top_n_ref(&size_rows, start, end, n);
            let query = |threads: usize| {
                Db::new(&f.engine)
                    .with_threads(threads)
                    .scan(MANY_SYMBOL)
                    .range(start, end)
                    .top_n(n)
                    .unwrap()
            };
            assert_eq!(query(1), expected, "n={n} range [{start}, {end}]");
            // Repeated, so a result that depended on which thread got where
            // first would show up.
            let iterations = if n == 10 { 50 } else { 5 };
            for _ in 0..iterations {
                for threads in [2, 3, 8] {
                    assert_eq!(
                        query(threads),
                        expected,
                        "n={n} range [{start}, {end}] at {threads} threads"
                    );
                }
            }
        }
    }

    // The design really has the ties described above: the top 10 holds the
    // early block's 5 winners, the 4 single ones and one of the late block's.
    let top10 = top_n_ref(&size_rows, i64::MIN, i64::MAX, 10);
    assert!(top10.iter().all(|e| e.volume == WIN));
    assert_eq!(top10[9].ts, ts(25, 100));
}

/// Flips one byte in the middle of the single block of segment `segment`,
/// so the block fails its CRC check. Returns that block's stored CRC.
fn corrupt_segment_block(f: &ManyFixture, segment: usize) -> u32 {
    let path = f
        .dir
        .path()
        .join(&f.engine.manifest().segments[segment].path);
    let mut bytes = std::fs::read(&path).unwrap();
    let reader = SegmentReader::open(bytes.clone()).unwrap();
    let meta = &reader.block_index[0];
    let at = meta.file_offset as usize + meta.byte_len as usize / 2;
    bytes[at] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    meta.crc32c
}

/// The stored CRC of the block a query failed on, for every kernel and
/// thread count; panics unless every one failed with a CRC mismatch.
fn failing_crcs(engine: &Engine) -> Vec<u32> {
    let mut crcs = Vec::new();
    for threads in THREADS {
        let db = Db::new(engine).with_threads(threads);
        let all = || db.scan(MANY_SYMBOL).range(i64::MIN, i64::MAX);
        let errors = [
            all().vwap().map(|_| ()),
            all().top_n(10).map(|_| ()),
            all().bars(Interval::Min1).collect().map(|_| ()),
        ];
        for result in errors {
            match result {
                Err(query::Error::Storage(storage::Error::Format(
                    format::Error::Crc32Mismatch { stored, .. },
                ))) => crcs.push(stored),
                other => panic!("{threads} threads: expected a CRC error, got {other:?}"),
            }
        }
    }
    crcs
}

#[test]
fn corrupted_block_fails_at_every_thread_count() {
    let f = many_blocks_fixture();
    let later = corrupt_segment_block(&f, 12);
    let engine = open_engine(&f.dir);
    assert!(failing_crcs(&engine).iter().all(|&crc| crc == later));

    // With two bad blocks, the error is always the earlier block's, however
    // the threads happen to run.
    drop(engine);
    let earlier = corrupt_segment_block(&f, 5);
    assert_ne!(earlier, later);
    let engine = open_engine(&f.dir);
    for _ in 0..10 {
        assert!(failing_crcs(&engine).iter().all(|&crc| crc == earlier));
    }
}
