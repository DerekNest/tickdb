# tickdb performance log

One entry per attempt, kept or not, in the order they were tried. The plan
and the profile behind it are in `docs/PERF_PLAN.md`.

How to read the numbers: every benchmark is `./bench/run_benchmarks.sh` on
the same 2,000,000-trade synthetic CSV (`bench/gen_synthetic.py 2000000 42`),
run twice, on the machine in `docs/PERF_PLAN.md` section 1. "first" is a
query's first execution in a fresh process. "warm" is the median of 10 more
executions in the same process. Both runs are shown as `run 1 / run 2`.
Times are milliseconds.

Test gate for each entry: `cargo fmt --all -- --check`, `cargo clippy
--all-targets --all-features` with `-D warnings`, and `cargo test --workspace
--exclude sim`. The `sim` crate is left out per entry because its
1,000-seed chaos campaign takes about 50 minutes in a debug build on this
machine and depends only on `crates/raft`, which none of these changes touch.
The full `cargo test --workspace` was run before the first change (entry 0)
and after the last one (final entry).

## 0. Baseline and harness v2

**Tests before any change:** `cargo test --workspace`: 207 passed, 0 failed,
4 ignored (59 min 48 s, almost all of it the chaos campaign).

**Baseline with the harness as it was** (one execution per query):

| | tickdb | DuckDB |
|---|---|---|
| OHLCV 1-min | 152.2 / 116.1 | 102.9 / 98.7 |
| VWAP | 80.9 / 68.6 | 5.0 / 3.2 |
| top 10 | 103.9 / 85.2 | 9.2 / 4.7 |
| ingest, rows/s | 4.61M / 5.70M | 14.37M / 16.13M (CSV load only) |

**What changed in the harness, and why.** One execution per query was too
noisy to judge a 5% change (the two runs above differ by up to 30%), and
three things were unfair (details in `docs/PERF_PLAN.md` section 4):

- Both sides now run each query once ("first") and then 10 more times
  ("warm", median/min/max). The first-execution lines are unchanged, so the
  old method is still what "first" means.
- DuckDB's OHLCV SQL used `first(price ORDER BY ts_ns)`, which is slow. A
  second DuckDB OHLCV query using `arg_min`/`arg_max` over integer buckets is
  now timed too, and checked to return the same bars. It is about 2.7x
  faster, and it is the one tickdb is compared against from here on. This
  makes tickdb's OHLCV gap look worse than the published 1.5x, because the
  published figure was against the slow query.
- The script prints the machine, the DuckDB and Polars versions, and DuckDB's
  thread count. `DUCKDB_THREADS` pins it.
- Not fixed, only stated: tickdb's segment is copied into memory when the
  engine opens, before its clock starts. DuckDB reads the Parquet file from
  the page cache inside its timed query.

**Baseline with harness v2** (quiet machine):

| | tickdb first | tickdb warm | DuckDB first | DuckDB warm | warm gap |
|---|---|---|---|---|---|
| OHLCV 1-min (DuckDB tuned SQL) | 121.1 / 127.6 | 98.3 / 99.1 | 22.7 / 23.3 | 23.2 / 23.4 | 4.2x |
| OHLCV 1-min (DuckDB published SQL) | | | 74.7 / 82.4 | 62.8 / 62.9 | 1.6x |
| VWAP | 59.2 / 59.4 | 59.0 / 59.4 | 2.8 / 3.1 | 2.5 / 2.7 | 22–24x |
| top 10 | 76.4 / 76.8 | 76.5 / 76.9 | 4.2 / 5.8 | 3.9 / 3.9 | 20x |

Ingest: tickdb 302 / 303 ms (6.6M rows/s). DuckDB CSV load 90 / 110 ms
(18–22M rows/s); CSV load plus Parquet write 130 / 150 ms.

Commit: see `git log` for "bench: repeat each query on both sides".

## 1. Decode only the columns each kernel reads — kept (`6a4a503`)

**What changed.** The scan used to hand each kernel a fully decoded block:
all five columns, every time. Now `Engine::scan_blocks` hands over a
`RawBlock` (checksummed and decompressed, nothing decoded) and each kernel
decodes the columns it reads. VWAP decodes price and size. OHLCV decodes ts,
price and size. Top N decodes size, and decodes ts and trade_id only when the
block has a row at least as large as the current Nth place. A block whose
zone map (min and max timestamp) lies inside the query range needs no ts
check at all, so VWAP and top N skip the ts column for it; a block that
sticks out of the range still decodes ts and checks every row.

**Why it is faster.** Decoding the varint columns was about 40 ms of every
query, and most queries don't read most columns. Not doing the work is the
whole trick. The file format is unchanged; only the reader got lazier.

**Tests added first.** The existing differential tests never flushed, so they
only exercised the memtable, not segment blocks. New tests flush 150,000
rows (three blocks) in three layouts and compare every kernel with its naive
reference over about 30 ranges, including ends exactly on and strictly
inside block boundaries. They passed on the old code before the change.

| warm, ms | before | after | DuckDB | gap after |
|---|---|---|---|---|
| OHLCV | 98.3 / 99.1 | 84.2 / 84.3 | 23.2 / 23.2 | 3.6x |
| VWAP | 59.0 / 59.4 | 35.6 / 35.7 | 2.6 / 2.7 | 13–14x |
| top 10 | 76.5 / 76.9 | 61.9 / 62.0 | 3.9 / 3.9 | 16x |

First execution: OHLCV 103.9 / 104.0, VWAP 35.8 / 35.9, top 10 61.6 / 61.6.
Results unchanged: VWAP `43244.62954372858` bit for bit, 33,333 bars, same
top 10. Gate: 199 passed, 0 failed, 3 ignored (sim excluded).

**Known side effect.** A column that is corrupt but still passes the block
CRC no longer raises an error in a query that doesn't read it.

## 2. OHLCV: one map lookup per run of rows — kept (`853303a`)

**What changed.** The OHLCV loop used to find each row's bar with two
128-bit divisions and a `BTreeMap` lookup, 2,000,000 times, to build 33,333
bars. Now the bar being built lives in local variables with its bucket's
first and last timestamp. A row inside that interval updates the local bar
with two comparisons. Only a row outside it ends the run: the finished bar is
merged into the map once and the bucket arithmetic runs once for the new bar.

**Why it is faster.** Rows come out of a block in time order, so about 60 in
a row belong to the same minute. The expensive step now runs once per run
instead of once per row. Nothing relies on the order for correctness: an
out-of-order row just ends the run early, and a unit test feeds shuffled rows
to prove the result equals row-at-a-time processing.

| warm, ms | before | after | DuckDB (tuned SQL) | gap after |
|---|---|---|---|---|
| OHLCV | 84.2 / 84.3 | 45.0 / 45.2 | 23.2 / 23.3 | 1.9x |

First execution: 71.8 / 71.9 (was 103.9 / 104.0). VWAP and top 10 unchanged
within 3%. All 33,333 bars identical to before, field by field, on the
benchmark data. Gate: 204 passed, 0 failed, 3 ignored.

## 3. Top N: compare with Nth place before touching the heap — kept (`dc823dc`)

**What changed.** Every row used to be pushed onto the heap and the smallest
entry popped straight back off: about 2,000,000 heap operations to keep 10
trades. Now each row's size is first compared with the current tenth-place
volume, held in a local variable. A smaller row is skipped on that one
comparison. A row of equal volume is skipped unless its timestamp is earlier
than tenth place's, which is exactly the case where push-then-pop would have
thrown it out again.

**Why it is faster.** Almost every row loses to tenth place, and finding that
out costs one integer comparison instead of two heap operations.

| warm, ms | before | after | DuckDB | gap after |
|---|---|---|---|---|
| top 10 | 60.4 / 60.8 | 44.2 / 44.2 | 3.9 / 3.9 | 11x |

First execution: 44.3 / 44.6 (was 60.4 / 60.4). Top 1, 10 and 100 identical
to before on the benchmark data. Warm OHLCV read 46.3 / 46.4 in this run
against 45.0 / 45.2 in the previous one with no OHLCV code changed; treat
differences of 3% between builds as noise. Gate: 206 passed, 0 failed,
3 ignored.

**Tie behaviour.** For rows with distinct (volume, timestamp) the result is
the same as before. An exact (volume, timestamp) duplicate of the last place
is now skipped, so the first one seen keeps its place; before, that depended
on the heap's internal layout.

## 4. Blocks on several threads, merged in block order — kept (`8d023e6`)

**What changed.** A query now lists the blocks it must visit
(`Engine::scan_units`), and worker threads (`std::thread::scope`, no new
dependency) each take the next block number from a shared counter. A worker
turns its block into a small partial result: a sum and a volume for VWAP, the
block's finished bars for OHLCV, the block's own top N for top N. The calling
thread then combines the partials in block order. `Db::with_threads(n)` sets
the count; the default is the number of cores. One block or one thread spawns
nothing.

**Why it is faster.** After items 1–3 nearly all the time was checksumming,
decompressing and decoding blocks, and every block can be done without
looking at any other. This machine has 10 cores (4 fast, 6 slow) and the
query was using one.

**Why the answer doesn't depend on the thread count.** Threads only decide who
computes each block's partial result. The partials are always combined on one
thread in block order, so 1 thread and 10 threads do the same arithmetic in
the same order. The tests assert bit-for-bit equality at 1, 2, 3 and 8
threads. For top N the workers share a lower bound on the final Nth-place
volume so they can skip decoding blocks with no candidate; the merge only
keeps candidates at or above the bound's final value, which is the same on
every run.

| warm, ms | before | after (10 threads) | DuckDB (10 threads) | gap after |
|---|---|---|---|---|
| OHLCV | 46.3 / 46.4 | 9.0 / 9.1 | 23.7 / 24.4 (tuned SQL) | tickdb 2.6x faster |
| VWAP | 35.7 / 35.8 | 5.7 / 5.8 | 2.6 / 2.6 | 2.2x |
| top 10 | 44.2 / 44.2 | 7.1 / 7.2 | 4.0 / 4.0 | 1.8x |

First execution: OHLCV 14.9 / 19.4, VWAP 7.1 / 9.7, top 10 8.6 / 8.6.

One thread on both sides (`TICKDB_QUERY_THREADS=1 DUCKDB_THREADS=1`), warm:

| ms | tickdb | DuckDB |
|---|---|---|
| OHLCV | 47.2 / 48.1 | 73.6 / 75.1 |
| VWAP | 35.9 / 36.7 | 10.6 / 10.9 |
| top 10 | 44.8 / 44.9 | 13.4 / 13.4 |

So single-threaded tickdb did not regress (within 2–3% of item 3), and the
speed-up from 10 cores is about 5–6x for tickdb and about 3–4x for DuckDB.

**VWAP's last digits changed, and got more accurate.** VWAP is now the sum
of per-block subtotals instead of one running sum over 2,000,000 products.
The result moved from `43244.62954372858` to `43244.62954368667`. An exact
integer computation gives 43244.629543686658…, and DuckDB prints
`43244.6295436887`. OHLCV bars and top N are identical to before.

**On the OHLCV result.** tickdb is now faster than DuckDB here, on this data,
against the fastest correct DuckDB SQL I found. The reason is specific:
tickdb stores trades sorted by time, so building bars is a single pass with a
few comparisons per row, while DuckDB runs a general hash aggregation that
can't assume the Parquet file is sorted. It is not a claim about DuckDB in
general, and there may be a faster way to ask DuckDB that I didn't find.

**Left as it is.** Bars for all blocks are held until the merge (about
126 MB for 1-second bars over this data set). The HTTP server holds the
engine lock for the whole query as before, and a query now uses every core
while it does. Gate: 212 passed, 0 failed, 3 ignored.
