//! Queries must give the same answer whatever state the engine is in.
//!
//! The same trades can sit in the memtable, in one segment, spread over
//! several segments, or in two places at once (a write replayed after a
//! crash, or re-applied by Raft after a restart). None of that may show in a
//! query result. Each test here builds one of those states and compares the
//! real query path with a naive reference over the plain list of trades.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use rand::{rngs::SmallRng, seq::SliceRandom, Rng, SeedableRng};

use format::dz::Decimal64;
use format::types::{Side, SymbolId, Trade};
use query::agg::{ohlcv_ref, top_n_ref, vwap_ref, Bar};
use query::builder::{Db, Interval};
use storage::{Engine, FsyncPolicy};

static DIR_CTR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let n = DIR_CTR.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "tickdb_scan_correctness_{}_{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &TempDir) -> Engine {
    Engine::open(&dir.0, FsyncPolicy::Never).unwrap()
}

const BASE: i64 = 1_705_276_800_000_000_000;
const SEC: i64 = 1_000_000_000;

fn trade(symbol: SymbolId, ts: i64, mantissa: i64, exponent: i8, size: u64, id: u64) -> Trade {
    Trade {
        symbol,
        ts,
        price: Decimal64 { mantissa, exponent },
        size,
        side: Side::Buy,
        trade_id: id,
    }
}

fn price(t: &Trade) -> f64 {
    t.price.mantissa as f64 * 10f64.powi(t.price.exponent as i32)
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
}

/// Compares every query over `[start, end)` with the reference over
/// `trades`, which must hold each trade once, sorted by `(ts, trade_id)`.
fn check_all(engine: &Engine, name: &str, trades: &[Trade], start: i64, end: i64, ctx: &str) {
    let rows: Vec<(i64, f64, u64)> = trades.iter().map(|t| (t.ts, price(t), t.size)).collect();

    for threads in [1, 4] {
        let db = Db::new(engine).with_threads(threads);
        let ctx = format!(
            "{ctx}, {threads} threads, range [{}, {})",
            start - BASE,
            end - BASE
        );

        let bars = db
            .scan(name)
            .range(start, end)
            .bars(Interval::Sec10)
            .collect()
            .unwrap();
        let want: Vec<Bar> = ohlcv_ref(&rows, start, end, 10 * SEC);
        assert_eq!(bars.len(), want.len(), "{ctx}: number of bars");
        for (b, w) in bars.iter().zip(&want) {
            assert_eq!(b.ts, w.ts, "{ctx}: bar ts");
            assert_eq!(b.volume, w.volume, "{ctx}: volume of bar {}", b.ts - BASE);
            assert_eq!(
                b.trade_count,
                w.trade_count,
                "{ctx}: count of bar {}",
                b.ts - BASE
            );
            for (what, x, y) in [
                ("open", b.open, w.open),
                ("high", b.high, w.high),
                ("low", b.low, w.low),
                ("close", b.close, w.close),
            ] {
                assert!(
                    close(x, y),
                    "{ctx}: {what} of bar {}: got {x}, want {y}",
                    b.ts - BASE
                );
            }
        }

        // VWAP, top N and the trade list include the end of the range.
        let last = end - 1;
        let vwap = db.scan(name).range(start, last).vwap().unwrap();
        match (vwap, vwap_ref(&rows, start, last)) {
            (Some(v), Some(w)) => assert!(close(v, w), "{ctx}: vwap: got {v}, want {w}"),
            (v, w) => assert_eq!(v, w, "{ctx}: vwap"),
        }

        let ids: Vec<(i64, u64, u64)> = trades.iter().map(|t| (t.ts, t.size, t.trade_id)).collect();
        let top: Vec<u64> = db
            .scan(name)
            .range(start, last)
            .top_n(7)
            .unwrap()
            .iter()
            .map(|e| e.volume)
            .collect();
        let want: Vec<u64> = top_n_ref(&ids, start, last, 7)
            .iter()
            .map(|e| e.volume)
            .collect();
        assert_eq!(top, want, "{ctx}: top 7 volumes");

        let got: Vec<(i64, u64)> = db
            .scan(name)
            .range(start, last)
            .collect_trades()
            .unwrap()
            .iter()
            .map(|t| (t.ts, t.trade_id))
            .collect();
        let want: Vec<(i64, u64)> = trades
            .iter()
            .filter(|t| t.ts >= start && t.ts <= last)
            .map(|t| (t.ts, t.trade_id))
            .collect();
        assert_eq!(got, want, "{ctx}: trade list");
    }
}

/// `n` trades with strictly increasing ts, about 5 per 10-second bar.
fn gen(rng: &mut SmallRng, symbol: SymbolId, n: usize) -> Vec<Trade> {
    let mut ts = BASE;
    (0..n)
        .map(|i| {
            ts += rng.gen_range(1..=4 * SEC);
            trade(
                symbol,
                ts,
                5_000_000 + rng.gen_range(-500..=500),
                -2,
                rng.gen_range(1..=1000),
                i as u64,
            )
        })
        .collect()
}

// ── A write that arrives twice ────────────────────────────────────────────────

/// Raft re-applies the whole log after a restart, and WAL recovery replays
/// writes that already reached a segment if the process died between
/// registering the segment and truncating the WAL. Either way the engine
/// holds the same trades in a segment and in the memtable.
#[test]
fn replayed_writes_are_counted_once() {
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let sym = engine.intern_symbol("S").unwrap();
    let trades = gen(&mut SmallRng::seed_from_u64(1), sym, 500);

    engine.ingest(&trades).unwrap();
    engine.flush().unwrap();
    engine.ingest(&trades).unwrap(); // the replay
    let end = trades.last().unwrap().ts + 1;
    check_all(&engine, "S", &trades, BASE, end, "segment + memtable");

    engine.flush().unwrap();
    check_all(&engine, "S", &trades, BASE, end, "two segments");

    engine.ingest(&trades).unwrap();
    engine.ingest(&trades).unwrap();
    check_all(
        &engine,
        "S",
        &trades,
        BASE,
        end,
        "two segments + memtable twice",
    );
}

/// The same thing through a real restart: the segment is registered but the
/// WAL still has the writes (put back here by hand, as a crash would leave it).
#[test]
fn crash_between_flush_and_wal_truncate_does_not_double_count() {
    let dir = TempDir::new();
    let trades;
    {
        let mut engine = open(&dir);
        let sym = engine.intern_symbol("S").unwrap();
        trades = gen(&mut SmallRng::seed_from_u64(2), sym, 300);
        engine.ingest(&trades).unwrap();
        let wal = std::fs::read(dir.0.join("WAL")).unwrap();
        engine.flush().unwrap();
        drop(engine);
        std::fs::write(dir.0.join("WAL"), wal).unwrap();
    }
    let engine = open(&dir);
    check_all(
        &engine,
        "S",
        &trades,
        BASE,
        trades.last().unwrap().ts + 1,
        "recovered",
    );
}

/// A segment of three blocks with trades at the same instant on both sides of
/// a block edge, and a replay that covers that edge. Only the blocks the
/// replay touches need merging; the third stays on its own.
#[test]
fn replay_across_a_block_edge_is_counted_once() {
    use format::segment::BLOCK_ROWS;
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let sym = engine.intern_symbol("S").unwrap();
    let mut trades = gen(&mut SmallRng::seed_from_u64(4), sym, 2 * BLOCK_ROWS + 500);
    let edge = trades[BLOCK_ROWS - 5].ts;
    for t in &mut trades[BLOCK_ROWS - 5..BLOCK_ROWS + 5] {
        t.ts = edge;
    }
    engine.ingest(&trades).unwrap();
    engine.flush().unwrap();
    let end = trades.last().unwrap().ts + 1;
    let overlaps = |engine: &Engine| {
        let units = engine.scan_units(sym, BASE, end);
        let merged = units
            .iter()
            .filter(|u| matches!(u, storage::ScanUnit::Overlap(_)));
        (units.len(), merged.count())
    };
    assert_eq!(overlaps(&engine), (3, 0), "one segment never needs merging");

    engine
        .ingest(&trades[BLOCK_ROWS + 2..BLOCK_ROWS + 300])
        .unwrap();
    assert_eq!(overlaps(&engine), (2, 1));
    let (a, b) = (trades[BLOCK_ROWS - 900].ts, trades[BLOCK_ROWS + 900].ts);
    check_all(&engine, "S", &trades, a, b, "around the edge");
    check_all(&engine, "S", &trades, BASE, end, "everything");
}

// ── Late data ─────────────────────────────────────────────────────────────────

/// Trades flushed later can be older. Open and close must follow time, not
/// the order the segments were written in.
#[test]
fn open_and_close_follow_time_when_late_data_is_flushed_later() {
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let sym = engine.intern_symbol("S").unwrap();
    // One bar: 100 is the first price and 103 the last.
    let all: Vec<Trade> = (0..4)
        .map(|i| trade(sym, BASE + i * SEC, 100 + i, 0, 1, i as u64))
        .collect();

    engine.ingest(&all[2..]).unwrap();
    engine.flush().unwrap();
    engine.ingest(&all[..2]).unwrap();
    engine.flush().unwrap();
    check_all(
        &engine,
        "S",
        &all,
        BASE,
        BASE + 10 * SEC,
        "disjoint, out of order",
    );
}

// ── Sub-ranges over flushed data ──────────────────────────────────────────────

/// A block is read whole; rows outside the asked range must not come out.
#[test]
fn sub_range_over_a_segment_returns_only_that_range() {
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let sym = engine.intern_symbol("S").unwrap();
    let trades = gen(&mut SmallRng::seed_from_u64(3), sym, 200);
    engine.ingest(&trades).unwrap();
    engine.flush().unwrap();
    check_all(
        &engine,
        "S",
        &trades,
        trades[50].ts,
        trades[120].ts,
        "middle of one block",
    );
}

/// The range picks the left rows. A left row at the start of the range must
/// still see the latest right row before it, if it is within the tolerance,
/// and the answer must not depend on whether the data was flushed.
#[test]
fn asof_sub_range_is_the_same_before_and_after_a_flush() {
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let l = engine.intern_symbol("L").unwrap();
    let r = engine.intern_symbol("R").unwrap();
    let left: Vec<Trade> = (0..20)
        .map(|i| trade(l, BASE + i * 10, 1, 0, 1, i as u64))
        .collect();
    let right: Vec<Trade> = (0..20)
        .map(|i| trade(r, BASE + i * 10 - 3, 1, 0, 1, i as u64))
        .collect();
    engine.ingest(&left).unwrap();
    engine.ingest(&right).unwrap();

    let run = |engine: &Engine| -> Vec<(i64, Option<i64>)> {
        Db::new(engine)
            .asof("L", "R")
            .range(BASE + 50, BASE + 100)
            .tolerance_ns(5)
            .collect()
            .unwrap()
            .iter()
            .map(|row| (row.left_ts - BASE, row.right_ts.map(|ts| ts - BASE)))
            .collect()
    };
    let want: Vec<(i64, Option<i64>)> = (5..=10).map(|i| (i * 10, Some(i * 10 - 3))).collect();
    assert_eq!(run(&engine), want, "memtable");
    engine.flush().unwrap();
    assert_eq!(run(&engine), want, "segment");
}

// ── Prices with different exponents ───────────────────────────────────────────

/// 100.5 and 100.25 have different exponents. Both must keep their value
/// while they are in the memtable, not only once they are in a segment.
#[test]
fn mixed_exponents_keep_their_prices_in_the_memtable() {
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let sym = engine.intern_symbol("S").unwrap();
    let trades = vec![
        trade(sym, BASE, 1005, -1, 1, 0),
        trade(sym, BASE + 1, 10_025, -2, 1, 1),
        trade(sym, BASE + 2, 99, 0, 1, 2),
    ];
    engine.ingest(&trades).unwrap();
    check_all(&engine, "S", &trades, BASE, BASE + 10, "memtable");
    engine.flush().unwrap();
    check_all(&engine, "S", &trades, BASE, BASE + 10, "segment");
}

/// Prices too far apart to share one exponent in an i64.
#[test]
fn prices_that_cannot_share_an_exponent_keep_their_value() {
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let sym = engine.intern_symbol("S").unwrap();
    let trades = vec![
        trade(sym, BASE, i64::MAX / 2, 0, 1, 0),
        trade(sym, BASE + 1, 12_345, -5, 1, 1),
    ];
    engine.ingest(&trades).unwrap();
    check_all(&engine, "S", &trades, BASE, BASE + 10, "memtable");
    engine.flush().unwrap();
    check_all(&engine, "S", &trades, BASE, BASE + 10, "segment");
}

/// Sizes that add up to more than a u64 holds. The sum used to wrap around
/// in a release build and give a small volume and a huge VWAP.
#[test]
fn a_volume_over_64_bits_is_an_error_and_never_a_wrong_number() {
    let dir = TempDir::new();
    let mut engine = open(&dir);
    let sym = engine.intern_symbol("S").unwrap();
    let half = u64::MAX / 2;
    let mut query = |ts, size, id| {
        engine.ingest(&[trade(sym, ts, 100, 0, size, id)]).unwrap();
        if id == 1 {
            engine.flush().unwrap(); // so the sum is made of two parts
        }
        let db = Db::new(&engine);
        let scan = || db.scan("S").range(BASE, BASE + 10 * SEC);
        assert!(close(scan().vwap().unwrap().unwrap(), 100.0));
        scan().bars(Interval::Sec10).collect()
    };
    assert_eq!(query(BASE, half, 0).unwrap()[0].volume, half);
    assert_eq!(query(BASE + 1, half, 1).unwrap()[0].volume, u64::MAX - 1);
    for id in 2..4 {
        assert!(matches!(
            query(BASE + 2, half, id),
            Err(query::Error::VolumeOverflow { bar_ts: BASE })
        ));
    }
}

// ── Everything at once ────────────────────────────────────────────────────────

/// Random trades, sent in random batches in random order, some of them
/// twice, with flushes at random points. Any range must match the reference.
#[test]
fn random_histories_match_the_reference_50_seeds() {
    for seed in 0..50 {
        let mut rng = SmallRng::seed_from_u64(1000 + seed);
        let dir = TempDir::new();
        let mut engine = open(&dir);
        let sym = engine.intern_symbol("S").unwrap();
        let mut trades = gen(&mut rng, sym, 400);
        // Many trades at the same instant, and prices with fewer decimals.
        for i in 1..trades.len() {
            if rng.gen_bool(0.3) {
                trades[i].ts = trades[i - 1].ts;
            }
            if rng.gen_bool(0.2) {
                trades[i].price = Decimal64 {
                    mantissa: trades[i].price.mantissa / 100,
                    exponent: 0,
                };
            }
        }
        // Ids that start again after a while, as with a source that numbers
        // each day's trades from 0.
        if rng.gen_bool(0.5) {
            trades.iter_mut().for_each(|t| t.trade_id %= 60);
        }
        trades.sort_by_key(|t| (t.ts, t.trade_id));

        let mut batches: Vec<&[Trade]> = trades.chunks(rng.gen_range(10..80)).collect();
        for _ in 0..rng.gen_range(0..4) {
            batches.push(batches[rng.gen_range(0..batches.len())]);
        }
        if rng.gen_bool(0.7) {
            batches.shuffle(&mut rng);
        }
        for batch in batches {
            engine.ingest(batch).unwrap();
            if rng.gen_bool(0.3) {
                engine.flush().unwrap();
            }
        }

        let last = trades.last().unwrap().ts;
        check_all(
            &engine,
            "S",
            &trades,
            BASE,
            last + 1,
            &format!("seed {seed}"),
        );
        for _ in 0..5 {
            let a = rng.gen_range(BASE..=last);
            let b = rng.gen_range(a + 1..=last + 1);
            check_all(&engine, "S", &trades, a, b, &format!("seed {seed}"));
        }
    }
}
