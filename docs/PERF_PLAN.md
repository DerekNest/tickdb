# tickdb query-speed plan

Written 2026-12-01, before any optimization code. Goal: close as much of the
query gap to DuckDB as the measurements allow, one change per commit, with
every kept change logged in `docs/PERF_LOG.md`.

Nothing in this plan changes the on-disk format. The format changes that the
profile points to are listed at the end as decisions for Derek, not as work
items.

## 1. Machine

| | |
|---|---|
| Machine | MacBook Air (Mac17,3), fanless |
| Chip | Apple M5, 10 cores (4 performance + 6 efficiency) |
| RAM | 16 GB |
| OS | macOS 26.6.2 (25G83) |
| Rust | rustc 1.96.1, cargo 1.96.1 |
| Python | 3.14.6 |
| DuckDB | 1.5.4 (Python package), 10 threads by default |
| Polars | 1.42.1 |

The July 2026 numbers in `docs/BENCHMARKS.md` did not record a machine, so
they can't be compared with these. Everything below was measured today on the
machine above. The laptop has no fan and other processes were running (load
average about 4.5), so single runs move by 10–30%.

## 2. Baseline, as the docs describe it

Method, unchanged: `python3 bench/gen_synthetic.py 2000000 42 > bench.csv`
(sha256 `10ebe2b0…fa2c7`), then `./bench/run_benchmarks.sh bench.csv BTCUSDT`
twice. Each query runs once per process, so every number is a cold first
execution.

| metric | tickdb (run 1, run 2) | DuckDB (run 1, run 2) | gap |
|---|---|---|---|
| ingest | 4.61M, 5.70M rows/s | 14.37M, 16.13M rows/s (CSV load only) | 2.5–3.5x |
| bytes per trade | 6.50 | 8.13 (Parquet + Zstd) | tickdb 20% smaller |
| OHLCV 1-min bars | 0.1522 s, 0.1161 s | 0.1029 s, 0.0987 s | 1.1–1.5x |
| VWAP full range | 0.0809 s, 0.0686 s | 0.0050 s, 0.0032 s | 14–25x |
| top 10 by volume | 0.1039 s, 0.0852 s | 0.0092 s, 0.0047 s | 9–22x |
| Polars VWAP | | 0.0529 s, 0.0073 s | |

Tests before any change: `cargo test --workspace`, 207 passed, 0 failed, 4 ignored.

## 3. Where the time goes

Measured with a scratch stage-timing program (not committed) that opens the
same ingested data directory, runs each stage over all 31 blocks, and takes
the median of 15 repetitions. Single thread.

### Queries

Every query, whatever it needs, pays for all of this first:

| stage | ms | note |
|---|---|---|
| crc32 of compressed blocks | 0.2 | |
| zstd decompress | 18.2 | 13.0 MB on disk to 25.6 MB of encoded columns |
| decode `ts` (delta-of-delta) | 8.8 | 7.9 MB encoded, about 4 bytes per row |
| decode `price` (delta + zigzag) | 6.5 (+0.4) | 2.0 MB, 1 byte per row; +0.4 copying `Decimal64` to a mantissa vec |
| decode `size` (varint) | 9.0 | 7.7 MB, about 3.8 bytes per row |
| decode `side` (RLE) | 7.3 | 2.0 MB |
| decode `trade_id` (varint) | 7.8 | 6.0 MB, 3 bytes per row |
| **scan total** | **58.2** | |

Then the kernel's own loop:

| kernel loop | ms | why |
|---|---|---|
| VWAP | 1.1 | already cheap |
| top 10 | 19.8 | pushes every row onto the heap and pops it again |
| OHLCV | 34.9 | one `BTreeMap` lookup and two `i128` divisions per row |

In-process medians of the full queries: OHLCV 100.4 ms, VWAP 60.4 ms,
top 10 77.9 ms. The stage sums explain them (58.2 + 1.1, 58.2 + 19.8,
58.2 + 34.9 + map overhead). The first execution in a process is about 20 ms
slower for OHLCV (page faults on about 66 MB of freshly allocated columns).

So:

- VWAP is 98% scan. It uses two of the five columns (`price`, `size`), which
  are 15.9 ms of the 39.8 ms of column decoding. `ts` is only needed for the
  range filter, and the block's zone map already answers that for every block
  that lies wholly inside the range.
- Top 10 is 75% scan and 25% heap churn. It needs `size` for every row, and
  `ts` and `trade_id` only for the handful of rows that make the list.
- OHLCV is 58% scan and 35% map work. It needs `ts`, `price`, `size`.
- All of the scan work is per block and independent across blocks, and it all
  runs on one thread. DuckDB runs on 10: its own VWAP goes from 2.6 ms to
  10.7 ms when limited to one thread.
- The kernels' arithmetic is not the bottleneck anywhere. The comment at the
  top of `crates/query/src/agg.rs` about hitting 100M rows/s/core is not
  true of the query as a whole.

### Ingest (CLI, about 310–430 ms for 2,000,000 rows)

| stage | ms |
|---|---|
| read file | 12–17 |
| parse CSV | 117–130 |
| WAL append + memtable insert | 33–42 |
| flush | 127–129 |
| — sort + dedup | 3 |
| — encode columns | 31 |
| — zstd compress | 65 |
| — write + fsync | 7 |
| — reopen segment | 1–5 |

Flush encodes and compresses 31 independent blocks one after another.

## 4. The harness is unfair in three places

Found while reproducing. Two of them favour tickdb.

1. **DuckDB's OHLCV query is written the slow way.** It uses
   `first(price ORDER BY ts_ns)` / `last(price ORDER BY ts_ns)` and buckets
   through `to_timestamp(ts_ns / 1e9)`. The same bars (checked equal) from
   `arg_min(price, ts_ns)` / `arg_max(price, ts_ns)` over `ts_ns // 60000000000`
   take 22–23 ms instead of 63–64 ms on a warm connection. The published
   "1.5x" OHLCV gap is against a handicapped DuckDB. Against the faster SQL
   the gap today is about 4.4x warm.
2. **DuckDB's first query pays its process start-up.** OHLCV runs first, and
   in the harness it took 99–103 ms; the identical query on a fresh connection
   in an already-warm process takes 63–64 ms. tickdb's first query pays a
   smaller warm-up (about 20 ms).
3. **tickdb's segment is already in memory when its clock starts.**
   `MmapSegment::open` copies the whole file into a `Vec` at `Engine::open`,
   outside the timed region. DuckDB opens and reads the Parquet file inside
   its timed query. On a page-cached 13 MB file this is small, but it is real
   and it favours tickdb.

Fix (item 0): run every query several times on both sides and report the
first execution and the median of the rest; add the faster DuckDB OHLCV SQL
next to the published one and use the faster one for the headline ratio; say
(3) in `docs/BENCHMARKS.md`. Then re-baseline both sides before any
optimization.

Each query was also timed once per run, which is too noisy to judge a 5% gain.
The repetitions fix that as well.

## 5. Ranked work items

"Expected" numbers are in-process medians on this machine, single thread
unless stated, derived from the stage table. They are predictions to be
checked, not claims.

Rule for every item: `cargo fmt --all -- --check`, `cargo clippy --all-targets
--all-features` with `-D warnings`, and `cargo test --workspace` must pass;
then two full benchmark runs. Keep the change only if the target query is
faster in both runs by more than the spread between the runs. Otherwise
revert and log why.

### 0. Benchmark harness v2 (no speed change)

- **Evidence:** section 4.
- **Change:** `query_only` runs each query 1 + 10 times and prints the first
  time and the median of the rest; `compare_duckdb_parquet.py` does the same
  and adds the `arg_min`/`arg_max` OHLCV; a `TICKDB_QUERY_THREADS` knob is
  reserved for item 4; the script prints the machine.
- **Risk:** none to the engine. The risk is to honesty, so both sides get the
  same treatment and the old single-shot numbers stay reproducible as the
  "first" column.
- **Verify:** old and new harness agree on first-execution times within noise.

### 1. Decode only the columns a query uses (projection pushdown)

- **Evidence:** column decoding is 39.8 ms of every query. VWAP needs 15.9 ms
  of it, top 10 needs 9.0 ms plus `ts`/`trade_id` for blocks that contain a
  winner, OHLCV needs 24.7 ms.
- **Change:** a projection (which columns) passed down through
  `Engine::scan` to `SegmentReader::decode_block`. Unrequested columns are not
  decoded. A block whose zone map lies fully inside the query range doesn't
  need `ts` for filtering. Top 10 decodes `size` first and decodes `ts` and
  `trade_id` only if the block has a row that beats the current tenth place.
- **Expected:** VWAP 60 to about 36 ms; top 10 78 to about 60 ms; OHLCV 100 to
  about 85 ms.
- **Risk:** medium. A kernel indexing a column that wasn't decoded must be
  impossible, not just untested. Edge blocks that straddle the range still
  need `ts`.
- **Verify:** differential tests, plus new tests for range-edge blocks and for
  a projected scan equal to the full scan on the projected columns.

### 2. OHLCV: one map lookup per bar instead of per row

- **Evidence:** 34.9 ms in the kernel loop, for 33,333 bars from 2,000,000
  rows. Rows arrive sorted by time inside a block, so about 60 consecutive
  rows fall in the same bar.
- **Change:** keep the current bar and its `[start, end)` in local variables.
  A row whose `ts` is inside that interval updates the local bar with one
  comparison. Only when a row leaves the interval does the kernel do the
  `i128` bucket arithmetic and merge the finished bar into the `BTreeMap`.
  Correctness doesn't depend on the input being sorted: an out-of-order row
  just ends the run early.
- **Expected:** kernel 35 to about 3 ms.
- **Risk:** low. Open/close semantics and the unbounded-range regression tests
  must hold.
- **Verify:** differential tests (50 seeds, large, unbounded range, sparse).

### 3. Top N: test against the current Nth place before touching the heap

- **Evidence:** 19.8 ms in the kernel loop: every row is pushed and then the
  smallest is popped, about 2,000,000 heap operations for 10 results.
- **Change:** once the heap holds N entries, skip any row that would not beat
  the heap's smallest. Only rows that enter the top N touch the heap (a few
  dozen on this data).
- **Expected:** kernel 20 to about 1 ms.
- **Risk:** low. Tie-breaking (volume, then earlier `ts`) must stay identical.
- **Verify:** differential tests, plus a test with tied volumes.

### 4. Decode and aggregate blocks in parallel

- **Evidence:** after items 1–3 almost all remaining time is zstd and varint
  decoding, per block, on one of 10 cores. DuckDB gets about 4x on VWAP from
  its threads on this machine.
- **Change:** each kernel gets a per-block partial result (VWAP: sum and
  volume; top N: a small heap; OHLCV: that block's bars). Worker threads
  (`std::thread::scope`, no new dependency) pull block numbers from a shared
  counter, and the partials are merged in block order, so the answer does not
  depend on the thread count. One block or one thread means no threads are
  spawned. `TICKDB_QUERY_THREADS` caps it.
- **Expected:** 3–5x on whatever is left (4 fast cores + 6 slow ones):
  VWAP to about 8–10 ms, top 10 to about 8–12 ms, OHLCV to about 12–15 ms.
- **Risk:** the highest in this plan. `Engine` is documented single-threaded;
  only the read-only segment bytes and block index may be shared. No `unsafe`.
  Thread start-up must not make small queries slower.
- **Verify:** differential tests at 1 and N threads giving identical results;
  the benchmark at 1 thread must not regress against the item-3 numbers.

### 5. zstd: one-shot decompress into a reused buffer

- **Evidence:** 18.2 ms. `zstd::decode_all` streams into a growing `Vec` and
  the result is then copied again into the output.
- **Change:** a reusable decompression context and a pre-sized buffer.
- **Expected:** 18 to 12–14 ms single thread (uncertain).
- **Risk:** low. Corrupt input must still return an error, not panic or
  over-allocate (the fuzz targets and the corruption tests cover this).

### 6. Faster varint column decode

- **Evidence:** 39.8 ms across five columns; `price` is one byte per value and
  still costs 6.5 ms. The decoder re-slices the input and checks for shift
  overflow on every byte, and `dz::decode` builds 16-byte `Decimal64` values
  that are immediately copied into an `i64` vec.
- **Change:** a batch decoder with a one-byte fast path, decoding prices
  straight to mantissas. No `unsafe`.
- **Expected:** 20–40% off the decode of the projected columns.
- **Risk:** medium: this is the code the fuzzers and proptests guard. Malformed
  input behaviour (errors, allocation guard) must not change.
- **Verify:** existing proptests and fuzz targets; `crates/format/benches`.

### 7. Build the bench crate like the workspace

- **Evidence:** `bench/tickdb_bench_rs` has its own `[profile.release]` with no
  LTO; the main workspace uses thin LTO.
- **Expected:** small or nothing. Cheap to try.

### 8. Ingest: encode and compress blocks in parallel during flush

- **Evidence:** flush is about 128 ms of about 310 ms, of which 96 ms is
  encoding and compressing 31 independent blocks in sequence.
- **Expected:** flush 128 to about 40 ms, ingest about 1.3x faster.
- **Risk:** medium. Block order in the file and footer must be unchanged, so
  the bytes written are identical to today's.
- **Verify:** crash-recovery tests; a test that the parallel writer produces
  the same bytes as the serial one.

### 9. Ingest: CSV parsing

- **Evidence:** 117–130 ms, about 60 ns per line, on one thread, copying each
  line into a buffer before splitting it.
- **Expected:** uncertain; attempt only if items 1–8 leave time.

### Stop rule

Stop when the list is done, or when three kept changes in a row each gain
under 5% on their target.

## 6. What this plan cannot fix: format decisions for Derek

(Update, December 22, 2026: format version 2 does item 1 and most of item 3,
with deltas rather than bit-packing. Item 2 is not done. Results are at the
top of `docs/BENCHMARKS.md`.)

After items 1–6, what remains of a VWAP query is mostly decompressing and
skipping columns it doesn't use. These need a format version bump, so they are
not done here:

1. **Compress each column separately.** Today the five columns of a block are
   one zstd frame, so VWAP must decompress all 25.6 MB to read 9.7 MB.
2. **A max-size entry in each block's zone map.** Top N could skip every block
   that cannot contain a winner without reading it.
3. **Cheaper encodings for three columns.** `trade_id` is stored as a plain
   varint (3 bytes per row; consecutive ids would delta to 1), `side` as RLE
   (about 1 byte per row on alternating sides; a bitmap is 1 bit), and `ts`
   and `size` as byte-wise varints, which can't be decoded several values at a
   time. Fixed-width bit-packing per block would be both smaller and faster.

## 7. What DuckDB will still win on

DuckDB reads Parquet columns that were stored as fixed-width or dictionary
pages and never has to walk varints byte by byte. Even with every item above,
tickdb decodes each value individually. The realistic outcome is single-digit
multiples on VWAP and top 10, not parity, and whatever OHLCV comes out at must
be compared against the faster DuckDB SQL from section 4.

## 8. Outcome (2026-12-01)

Every item was attempted, in order. Details and numbers for each are in
`docs/PERF_LOG.md`.

| item | result | commit |
|---|---|---|
| 0. harness v2 | done; later corrected to time DuckDB with Arrow output | `27ae54b`, `f9e62a3` |
| 1. decode only needed columns | kept | `6a4a503` |
| 2. OHLCV per-run accumulation | kept | `853303a` |
| 3. top-N cutoff check | kept | `dc823dc` |
| 4. blocks on several threads | kept | `8d023e6` |
| 5. one-shot zstd | kept | `3525dac` |
| 6. batch varint decode | kept | `6666f23` |
| 7. thin LTO for the bench crate | not kept (about 3%, inside noise) | none |
| 8. parallel flush | kept | `b7e40b1` |
| 9. CSV parsing | kept | `76818f0` |

Predictions against results, warm, 10 threads: VWAP predicted 8–10 ms,
measured 4.0; top 10 predicted 8–12 ms, measured 5.1–5.2; OHLCV predicted
12–15 ms, measured 6.8. The plan underestimated how well the per-block work
would spread over the cores and what the batch varint decoder would save.
Section 7 predicted DuckDB would still win VWAP and top 10; it does, by
1.3–1.5x at 10 threads and about 2.5x per core. Section 7 did not predict
that tickdb would come out ahead on OHLCV. The format decisions in section 6
are untouched.
