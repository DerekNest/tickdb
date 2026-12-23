## results on real trades (format version 2, 2026-12-22, commit b01130e)

every trade in BTCUSDT on binance on december 15, 2026: 1,890,915 of them. run on github's own machines, so anyone can repeat it: the workflow is `.github/workflows/bench.yml` and these numbers are [this run](https://github.com/DerekNest/tickdb/actions/runs/51248085484). each machine has 4 cores. duckdb is 1.5.4 and reads the same trades from parquet with zstd. its ohlcv sql is the fastest correct one i found. every cell is the median of 3 runs, each itself a median of 10 warm executions, in milliseconds. the 3 runs were within 5% of each other.

### queries, 4 threads on each side

| query | tickdb, arm | duckdb, arm | tickdb, x86 | duckdb, x86 | |
|---|---|---|---|---|---|
| ohlcv 1-min bars | 12.0 | 24.9 | 15.5 | 35.5 | tickdb 2.1x and 2.3x faster |
| top 10 by volume | 6.6 | 8.3 | 8.7 | 10.6 | tickdb 1.2-1.3x faster |
| vwap full range | 7.0 | 7.4 | 9.3 | 9.7 | about even |

polars does the vwap in 7.4 ms on arm and 7.5 on x86, so on x86 it beats both.

[a second run](https://github.com/DerekNest/tickdb/actions/runs/51252248879), after the crash-safety fixes, got slower machines for both, and a mac. tickdb took this share of duckdb's time:

| query | arm | x86 | m1 (virtual, 3 cores) |
|---|---|---|---|
| ohlcv 1-min bars | 14.6 of 30.1 ms (2.1x faster) | 19.6 of 48.4 (2.5x) | 17.2 of 59.5 (3.5x) |
| top 10 by volume | 8.3 of 11.5 (1.4x) | 10.7 of 15.4 (1.4x) | 9.6 of 21.1 (2.2x) |
| vwap full range | 8.7 of 9.8 (1.1x) | 11.8 of 14.1 (1.2x) | 10.4 of 21.1 (2.0x) |

so the ratios move by some tenths from run to run.

### one thread on each side

| query | tickdb, arm | duckdb, arm | tickdb, x86 | duckdb, x86 | |
|---|---|---|---|---|---|
| ohlcv 1-min bars | 43.1 | 80.1 | 48.5 | 71.9 | tickdb 1.9x and 1.5x faster |
| top 10 by volume | 20.5 | 27.1 | 23.5 | 23.2 | tickdb 1.3x faster on arm, even on x86 |
| vwap full range | 25.5 | 26.7 | 28.6 | 25.0 | even on arm, duckdb 1.1x faster on x86 |

### storage

| | real trades | synthetic trades |
|---|---|---|
| tickdb, version 2 | **3.06** bytes/trade | **2.74** |
| parquet, tuned | 3.99 | 3.18 |
| parquet as duckdb writes it from the csv | 6.72 | 8.13 |
| tickdb, version 1 | 8.03 | 6.50 |

all with zstd at level 3. "tuned" means prices, sizes and times stored as integers in parquet's v2 encodings, which is the smallest parquet i got at that level. at level 19 it's 3.89.

**version 1 was bigger than parquet on real trades.** i had only ever measured it on the synthetic ones, where it came out 20% smaller, and published that. the synthetic prices are written with two decimals and not eight, and the synthetic trades arrive at a steady rate. both happen to suit version 1. what changed in version 2 and why is in `docs/DESIGN.md`.

### the synthetic trades on the same machines, 4 threads

| query | tickdb, arm | duckdb, arm | tickdb, x86 | duckdb, x86 |
|---|---|---|---|---|
| ohlcv 1-min bars | 10.6 | 26.8 | 11.1 | 38.8 |
| top 10 by volume | 6.6 | 6.7 | 6.7 | 8.5 |
| vwap full range | 3.9 | 4.9 | 4.5 | 6.3 |

### version 2 against version 1

measured on the laptop from the next section while it was busy with other work, so only the ratio means something. the two versions took turns, 9 times each, at 10 threads. version 2 took 0.59 of the time on ohlcv, 0.41 on vwap and 0.47 on top 10 on the real trades, and 0.79, 0.38 and 0.45 on the synthetic ones.

### ingest

tickdb took in the real csv in 182-195 ms on arm and 194-362 ms on x86, about 10m rows/sec, with the wal not fsynced. duckdb loaded the same file into memory in about 180 ms on arm and 240 on x86. these do different work, see below.

### what is not verified

data larger than memory, many queries at once, the as-of join against anything, symbols other than BTCUSDT, and version 2 on an idle laptop.

### reproducing

run the `Benchmark` workflow from the actions tab of a fork, or locally:

```
pip install duckdb polars pyarrow pytz
./bench/download.sh --date 2026-12-15
./bench/run_benchmarks.sh bench/data/BTCUSDT-aggTrades-2026-12-15.csv BTCUSDT
```

`BENCH_REPS=<n>` sets the number of warm repetitions (default 10, 0 skips them). `TICKDB_QUERY_THREADS=<n>` caps tickdb's query threads and `DUCKDB_THREADS=<n>` sets duckdb's.

## results with format version 1 (synthetic trades, 2026-12-01, commit 76818f0)

everything from here on is about version 1 of the format and synthetic trades. one machine, one dataset, two runs. nothing here says how tickdb does on other hardware or on real data. the step-by-step record of how these numbers were reached, including the attempts that were dropped, is in `docs/PERF_LOG.md`. the machine and the profile that started the work are in `docs/PERF_PLAN.md`.

machine: macbook air (mac17,3), apple m5, 10 cores (4 performance + 6 efficiency), 16 gb, macos 26.6.2, rustc 1.96.1, duckdb 1.5.4 (10 threads), polars 1.42.1, pyarrow 24.0.0.

"first" is a query's first execution in a fresh process. "warm" is the median of 10 more executions in the same process. each cell is run 1 / run 2, in milliseconds. duckdb results are materialized as arrow tables.

### queries, default threads (tickdb 10, duckdb 10), warm

| query | tickdb warm | duckdb warm | tickdb first | duckdb first |
|---|---|---|---|---|
| ohlcv 1-min bars | 6.8 / 6.8 | 15.7 / 15.7 (tuned sql) | 15.9 / 10.9 | 16.1 / 16.0 (tuned sql) |
| vwap full range | 4.0 / 4.0 | 2.6 / 2.9 | 5.7 / 5.1 | 2.8 / 3.4 |
| top 10 by volume | 5.2 / 5.1 | 4.0 / 3.9 | 6.4 / 5.9 | 4.9 / 4.2 |

duckdb's ohlcv with the sql that was originally published here (`first(... ORDER BY)`) takes 26.8 / 27.0 ms warm and 34.2 / 29.5 ms first. that first number is also the first query in the process, so it includes duckdb's start-up. polars vwap: first 41.2 / 6.3, warm 2.4 / 2.3.

- **ohlcv**: tickdb is about 2.3x faster warm than duckdb's tuned sql (`arg_min`/`arg_max` over integer buckets, checked to return the same bars).
- **vwap**: duckdb is faster, about 1.4-1.5x warm (1.5x against the 2.6 run, 1.4x against the 2.9 run).
- **top 10**: duckdb is faster, about 1.3x warm.

### queries, one thread on each side (`TICKDB_QUERY_THREADS=1 DUCKDB_THREADS=1`), warm

| query | tickdb | duckdb |
|---|---|---|
| ohlcv | 32.6 / 32.6 | 65.4 / 66.9 (tuned sql) |
| vwap | 24.9 / 25.3 | 10.5 / 10.5 |
| top 10 | 32.7 / 33.0 | 13.2 / 13.2 |

per core, duckdb is still about 2.4x faster on vwap and about 2.5x on top 10, and tickdb is about 2x faster on ohlcv. tickdb closes most of the vwap and top-10 gap at 10 threads because its per-block work scales better across the cores of this machine. i only measured that on this machine.

### ingest, 2,000,000 rows

| | time | rows/sec |
|---|---|---|
| tickdb cli, `--fsync never` | 115 / 111 ms | 17.4m / 18.1m |
| tickdb, a second pair of runs | 98 / 108 ms | 20.5m / 18.5m |
| duckdb csv load into an in-memory table | 100 / 90 ms | 19.4m / 22.7m |
| duckdb csv load plus parquet+zstd write | 150 / 130 ms | 13.5m / 15.8m |

this is not apples to apples in either direction. tickdb's path parses the csv, writes a wal (not fsynced in this benchmark), fills the memtable, then sorts, compresses and fsyncs a segment. duckdb's load-only number writes nothing to disk. the second duckdb row writes a parquet file but has no wal. with the default 50 ms wal fsync policy tickdb would be slower than shown.

### storage

6.50 bytes/trade for tickdb against 8.13 for parquet+zstd, about 20% smaller. this did not hold on real trades, see the top of this page.

## reading these numbers honestly

**where duckdb still wins**: vwap and top 10, at 10 threads and more clearly per core. duckdb reads fixed-width or dictionary parquet pages. tickdb walks varints, and it must decompress all five columns of a block because they share one zstd frame, even for a query that reads two of them.

**where tickdb wins, and why**: ohlcv on this data. trades are stored sorted by time, so a bar is built in one pass with a few comparisons per row. duckdb runs a general hash aggregation that cannot assume the parquet file is sorted. this is a result for this one query on this one dataset, against the fastest correct duckdb sql i found. there may be a faster way to ask duckdb. it is not a claim about duckdb in general.

**how the duckdb results are timed**: they are materialized as arrow tables, which is the closest match to the rust `Vec` tickdb returns. an earlier version of the harness used `.fetchall()`, which converts the result to python objects inside the timed region. with `.fetchall()` duckdb's ohlcv is about 7-8 ms slower, so the margin would look bigger than it is. that mistake was made once already in this project (see `docs/PERF_LOG.md`, entry 4b), and the claim was corrected before it was published. the `before` rows in `docs/PERF_LOG.md` entry 0 were taken with `.fetchall()` for duckdb's ohlcv, so don't compare those duckdb numbers with the ones above.

**known harness asymmetry, still there**: tickdb's segment file is copied into memory when the engine opens, before the clock starts. duckdb reads the parquet file from the os page cache inside its timed query. on a 13 mb file the effect is small, but it favours tickdb.

**what changed since the earlier results below**: before this work, same machine and harness, warm and single-threaded: tickdb ohlcv 98.3 / 99.1 ms, vwap 59.0 / 59.4 ms, top 10 76.5 / 76.9 ms, ingest 302 / 303 ms (6.6m rows/sec). the changes are lazy per-column decode, per-run ohlcv accumulation, a cutoff check before the top-n heap, per-block work on several threads merged in block order, one-shot zstd decompression, a batch varint decoder, and a parallel flush and csv parse for ingest. each is logged in `docs/PERF_LOG.md` with its measurement, including one attempt (thin lto for the bench crate) that did nothing and was reverted.

**throughput targets**: the original per-core target, from a comment in `crates/query/src/agg.rs`, was at least 100m rows/sec/core. at one thread tickdb now does about 61m rows/sec on ohlcv, about 80m on vwap and about 61m on top 10 (2,000,000 rows over the warm time). all three are still under that target. at 10 threads the same arithmetic gives about 294m, 500m and 385m rows/sec, but that is the whole machine, not per core. 

**what is not verified**: real binance data (everything here is synthetic), other machines, data larger than memory, the as-of join against duckdb (it was never benchmarked against anything), and behaviour under concurrent queries. the http server holds the engine lock for the whole query, and a query now uses every core while it runs.

**what is not done**: three further options need an on-disk format change: compressing each column separately, a max-size entry in each block's zone map for top n, and cheaper encodings for `trade_id`, `side`, `ts` and `size`. they are listed in `docs/PERF_PLAN.md` section 6. (version 2 did the first and most of the third.)

**the project's other strengths** are the from-scratch raft consensus layer with deterministic simulation testing, and the crash-recovery argument for the storage engine. neither is a benchmark number.

## earlier results (july 2026, machine not recorded, old method)

these are kept for the history. the machine was not recorded, each query ran once per process, and duckdb's ohlcv used the slower `first(... ORDER BY)` sql. they cannot be compared with the results above, and the "reading these numbers" notes below describe the code as it was then, not now.

| metric | tickdb | duckdb / parquet | polars |
|---|---|---|---|
| ingest / csv load | 7.32m rows/sec (1 run only) | 20.05–20.67m rows/sec | — |
| on-disk bytes/trade | 6.50 | 8.13 (parquet+zstd) | — |
| ohlcv (1-min bars) | 0.126–0.132s (15.2–15.8m rows/sec) | **0.081–0.086s** (23.4–24.6m rows/sec) | — |
| vwap (full range) | 0.059–0.063s (31.8–33.8m rows/sec) | **0.0029–0.0032s** (621–697m rows/sec) | 0.0125–0.0469s (42.6–160.5m rows/sec, high variance) |
| top-10 by volume | 0.077–0.078s (25.7–26.0m rows/sec) | **0.0045–0.0082s** (245–441m rows/sec, high variance) | — |

### reading the earlier numbers

**ingest**: duckdb's csv load was roughly 2.7x faster. note this compares duckdb's raw csv parsing against tickdb's full ingest path (parse, wal write, memtable, flush) — not a fully apples-to-apples comparison, since tickdb's number includes durability guarantees duckdb's csv load doesn't provide.

**storage**: tickdb is genuinely 20% smaller than zstd-compressed parquet. this is the one number that held steady from the original benchmark. (not on real trades, as it turned out.)

**ohlcv**: duckdb won by roughly 1.5–1.6x. an earlier internal run reported tickdb as ~3x faster here; that result could not be reproduced on two separate reruns of the same 2m-row synthetic dataset and is considered stale or incorrect. the sparse `btreemap`-based bucket accumulation in `crates/query/src/agg.rs` trades a per-row tree insert for bounded memory on unbounded ranges — a deliberate correctness fix after an earlier dense-array version caused a catastrophic allocation on `range(i64::min, i64::max)` queries. that fix likely explained why the earlier number couldn't be reproduced. the 1.5–1.6x was against the slower duckdb sql, which made duckdb look slower than it needs to be; against the tuned sql the gap was larger, as `docs/PERF_LOG.md` entry 0 shows.

**vwap**: duckdb won by roughly 18–22x depending on the run. polars also beat tickdb, though polars' own number was unstable across runs (0.0125s vs 0.0469s), so treat that column as noisier than the others.

**top-10**: duckdb won by roughly 9–17x depending on the run.

**overall picture at the time**: duckdb beat tickdb on all three benchmarked query shapes, and tickdb's advantage was storage compactness. that is no longer the whole picture, see the results at the top.
