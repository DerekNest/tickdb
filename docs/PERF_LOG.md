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
| OHLCV | 46.3 / 46.4 | 9.0 / 9.1 | 23.7 / 24.4 (tuned SQL, `.fetchall()`) | see the correction in 4b |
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

**On the OHLCV result (corrected in 4b: the DuckDB figure in this table is
inflated by Python-object conversion, and the real margin is 1.8x, not
2.6x).** tickdb is now faster than DuckDB here, on this data,
against the fastest correct DuckDB SQL I found. The reason is specific:
tickdb stores trades sorted by time, so building bars is a single pass with a
few comparisons per row, while DuckDB runs a general hash aggregation that
can't assume the Parquet file is sorted. It is not a claim about DuckDB in
general, and there may be a faster way to ask DuckDB that I didn't find.

**Left as it is.** Bars for all blocks are held until the merge (about
126 MB for 1-second bars over this data set). The HTTP server holds the
engine lock for the whole query as before, and a query now uses every core
while it does. Gate: 212 passed, 0 failed, 3 ignored.

## 4b. Correction: DuckDB was paying for Python objects — harness fixed (`f9e62a3`)

**What was wrong.** The harness timed DuckDB with `.fetchall()`, which turns
the result into Python objects inside the timed region: 33,333 bars times 7
columns for OHLCV. tickdb's side only builds a Rust `Vec`. So DuckDB's OHLCV
time included work tickdb never did, and entry 4's "tickdb 2.6x faster" was
too generous to tickdb. Raised by the session that started this one before
the claim went anywhere but this log.

**Measured** (warm connection, median of 15, ms):

| DuckDB query | `.fetchall()` | Arrow table | numpy | `SELECT count(*) FROM (q)` |
|---|---|---|---|---|
| OHLCV, tuned SQL | 23.3 | 15.8 | 16.2 | 7.2 |
| OHLCV, published SQL | 64.2 | 29.6 | 40.6 | 18.5 |
| VWAP | 2.7 | 2.7 | 2.7 | 0.2 |
| top 10 | 4.0 | 3.9 | 4.3 | 2.4 |

The `count(*)` column is not a fair lower bound: DuckDB drops the
aggregates nobody reads (VWAP "runs" in 0.2 ms), so it is here only to show
that. VWAP and top 10 return 1 and 10 rows and don't move.

**Fix.** Every DuckDB query is now timed with `to_arrow_table()`, which keeps
the result columnar, the closest match to a Rust `Vec`. The `.fetchall()`
timings are still printed as `*_warm_fetchall` lines, as a footnote.

**Item 4 re-measured with the fixed harness** (same code as `8d023e6`, warm):

| ms | tickdb (10 threads) | DuckDB (10 threads, Arrow) | |
|---|---|---|---|
| OHLCV | 8.8 / 8.8 | 15.6 / 15.7 (tuned SQL) | tickdb 1.8x faster |
| VWAP | 5.6 / 5.7 | 2.6 / 2.7 | DuckDB 2.1x faster |
| top 10 | 7.0 / 7.0 | 3.9 / 3.9 | DuckDB 1.8x faster |

So the OHLCV claim survives, smaller: 1.8x, not 2.6x. Every DuckDB number
from here on is the Arrow one.

## 5. zstd: one-shot decompress into a pre-sized buffer — kept (`3525dac`)

**What changed.** `zstd::decode_all` is a streaming decoder: it grew a buffer
as it went, and the result was then copied again into the block's body. Now
the reader works out the largest a block can be from its row count (at most
42 bytes per row plus 20 bytes of section headers, capped at 65,536 rows, so
about 2.75 MB), reserves that once, and zstd writes the whole frame straight
into it.

**Why it is faster.** The decompression is the same work. The reallocations
and the extra copy of 25.6 MB are gone.

**Safety.** The frames don't carry their decompressed size, so the bound
comes from the row count, and a corrupt footer can't make the reader allocate
more than the cap. A frame that would decompress past the bound is an error.
Proptests compare the new path with `zstd::decode_all` on garbage, truncated
and bit-flipped frames.

| warm, ms | before | after | DuckDB | gap after |
|---|---|---|---|---|
| OHLCV | 8.8 / 8.8 | 8.4 / 8.4 | 15.6 / 15.8 | tickdb 1.9x faster |
| VWAP | 5.6 / 5.7 | 5.2 / 5.2 | 2.6 / 2.6 | 2.0x |
| top 10 | 7.0 / 7.0 | 6.5 / 6.5 | 3.9 / 4.0 | 1.7x |

Gains of 5–8%, both runs agreeing to 0.1 ms. Criterion, one block: 305.8 µs
to 252.6 µs (−17%). Tried and dropped: a per-thread reused decompression
context (−1.3%, not worth the code). Results identical; a freshly ingested
segment is byte-identical to the old one. Gate: 225 passed, 0 failed,
3 ignored.

**Behaviour difference.** A frame whose header asks for a window over 128 MB
used to be refused by the streaming decoder. The one-shot decoder doesn't
need a window, so it decodes such a frame, with the output still capped. The
writer never produces one.

## 6. Varint columns decoded 8 bytes at a time — kept (`6666f23`)

**What changed.** The old decoder handled one byte at a time: a new
sub-slice, a bounds check, an overflow check and a `Result` per byte. The new
`varint::decode_each` loads 8 bytes as one integer. If none of the 8 has its
continuation bit set, they are 8 one-byte values and all 8 are emitted at
once (nearly every price delta is one byte). Otherwise one bit operation
(`trailing_zeros` on the inverted continuation bits) says where the next
value ends, and its 7-bit groups are read out of the word. Values longer than
8 bytes and the last 7 bytes of a column go through the old scalar decoder,
so every error comes from the same code as before. Prices now decode straight
into mantissas with no intermediate `Decimal64` vector. No `unsafe`.

**Why it is faster.** Fewer branches and bounds checks per value, and for
prices 8 values per step.

| warm, ms | before | after | DuckDB | gap after |
|---|---|---|---|---|
| OHLCV | 8.4 / 8.4 | 6.7 / 6.8 | 15.7 / 15.8 | tickdb 2.3x faster |
| VWAP | 5.2 / 5.2 | 4.0 / 4.0 | 2.6 / 2.9 | 1.4–1.5x |
| top 10 | 6.5 / 6.5 | 5.1 / 5.3 | 3.9 / 4.0 | 1.3x |

First execution: OHLCV 11.6 / 13.7, VWAP 5.0 / 5.2, top 10 6.6 / 6.8.
Criterion, per 65,536 rows: ts 284 to 165 µs, price 224 to 22.5 µs, size 268
to 147 µs, trade_id 245 to 142 µs. Tried and dropped: a bit-trick gather for
multi-byte values (slower than the plain loop); a one-byte check alone (did
nothing for the multi-byte columns). Proptests compare the batch decoders
with scalar copies of the old ones on arbitrary bytes, values and errors.
Results and segment bytes identical. Gate: 232 passed, 0 failed, 3 ignored.

## 7. Thin LTO for the bench crate — not kept (reverted, no commit)

**What was tried.** `bench/tickdb_bench_rs` is its own Cargo workspace and
builds with `opt-level = 3` only; the main workspace adds `lto = "thin"`. The
bench profile was changed to match.

**Result.** Three runs of `query_only`, 20 warm repetitions each: OHLCV
6.5 / 6.5 / 6.5 ms against 6.7 / 6.8 before (about 3%), VWAP 4.0 / 4.6 / 4.0
against 4.0 / 4.0, top 10 5.2 / 5.2 / 5.1 against 5.1 / 5.3. Nothing outside
the 3% build-to-build noise seen in entry 3, so by the plan's rule it was
reverted. The hot code is already inside the `format` and `query` crates
where the compiler can inline it without LTO.

## 8. Flush: encode and compress blocks on several threads — kept (`b7e40b1`)

**What changed.** Writing a segment used to encode and zstd-compress its
blocks one after another. `write_block` is now two steps: `encode_block`, a
pure function from one chunk of trades to its compressed bytes and stats, and
`append_block`, which adds the bytes to the file and records the offset.
`add_trades` runs the first step for all chunks on several threads (the same
ordered parallel map the queries use, moved down into the `format` crate)
and then appends the results in order on one thread.

**Why it is faster.** Flush was about 128 ms of a 300 ms ingest, and 96 ms of
that was encoding and compressing 31 blocks that don't depend on each other.

**Why the file is byte-identical.** Threads only produce each block's bytes.
The order of blocks in the file and each block's offset are still decided by
one thread, in the original order. A test writes the same input at 1, 2, 3
and 8 threads and compares the files byte for byte; the benchmark segment
equals the old one from byte 16 on (bytes 8–15 are the creation time).

| ingest, 2,000,000 rows | before | after | DuckDB CSV load | DuckDB load + Parquet write |
|---|---|---|---|---|
| time, ms | 302 / 303 | 241 / 231 | 90 / 110 | 130 / 150 |
| rows/s | 6.6M | 8.3M / 8.7M | 22.5M / 18.8M | 15.6M / 13.0M |

About 22% faster. Queries unchanged (OHLCV 6.8, VWAP 4.0, top 10 5.1–5.2 ms
warm). Gate: 233 passed, 0 failed, 3 ignored. Flush and compaction now use
every core while they run.

## 9. CSV parsing: one pass per line, on several threads — kept (`76818f0`)

Two steps landed in one commit; the parse-only timings below separate them.

**Step 1, a fast path for ordinary lines.** The old parser copied each line
into a buffer, walked it once to find the commas, then walked each field
again with an overflow check on every digit: about 55 ns per line. The new
fast path reads each field digit by digit straight up to its comma, once,
out of a large buffer, and skips the per-digit overflow check wherever the
field's length proves overflow impossible. Any line that isn't plain (the
first line, blank lines, wrong field counts, signs, very long numbers, bad
bytes) is handed to the original parsing code, unchanged, so every error and
edge case is decided by the same code as before.

**Step 2, threads.** The input is read 8 MiB at a time (it still works on
stdin), cut at line boundaries into pieces, and the pieces are parsed on
several threads with the same ordered parallel map as entries 4 and 8. One
thread then copies the trades into 4,096-row batches in file order and calls
the ingest callback, so the WAL records and everything after them are the
same as before, including stopping at the first bad line.

Parse only, whole file in memory, median of 11 (agent's harness, machine
somewhat busy): old 110 ms; step 1 on one thread 51 ms; step 2 on 10 threads
14 ms.

| ingest, 2,000,000 rows | before | after | DuckDB CSV load | DuckDB load + Parquet write |
|---|---|---|---|---|
| time, ms | 241 / 231 | 115 / 111 (also 98 / 108 in a second pair of runs) | 100 / 90 | 150 / 130 |
| rows/s | 8.3M / 8.7M | 17.4M / 18.1M (20.5M / 18.5M) | 19.4M / 22.7M | 13.5M / 15.8M |

About 2.1x faster than entry 8 and 2.6–3.1x faster than the starting point.
tickdb's ingest (parse, WAL with `--fsync never`, memtable, sort, encode,
compress, write and fsync the segment) now takes about as long as DuckDB
loading the CSV into memory, and less than DuckDB loading it and writing
Parquet. The WAL is not fsynced in this benchmark, as before; with the
default 50 ms fsync policy tickdb would be slower.

Tests: a verbatim copy of the old parser is kept in the test module, and
proptests compare old and new on generated CSV (valid rows, injected faults,
CRLF, missing final newline, windows of a few bytes so lines straddle
windows constantly), checking every batch and the final result. Ingest from
a file and from stdin both give a segment byte-identical to the old one.
Gate: 243 passed, 0 failed, 3 ignored.

**Found, not fixed.** The original price parser overflows on a fraction of
19 or more digits and on exactly `-9223372036854775808` (a panic in debug
builds, a garbage price in release). The new code sends those lines to the
same original code, so the behaviour is unchanged.

## Final. Full test suite and where it ended

**Tests after the last change:** `cargo test --workspace`, including the
1,000-seed chaos campaign: 266 passed, 0 failed, 4 ignored (207 passed
before the work; the 59 new tests are the segment-path differential tests,
thread-count equality tests, decoder and parser comparisons against copies
of the old code, and the byte-identical writer test). The run was on the code
of commit `76818f0`; only documentation changed after it. Its wall time
(15 h 37 min) is not meaningful: the laptop hibernated overnight in the
middle of it.

**Before and after** (warm, ms, run 1 / run 2; DuckDB 1.5.4, 10 threads,
Arrow output, tuned OHLCV SQL):

| | tickdb before | tickdb after | DuckDB | after |
|---|---|---|---|---|
| OHLCV 1-min | 98.3 / 99.1 | 6.8 / 6.8 | 15.7 / 15.7 | tickdb about 2.3x faster |
| VWAP | 59.0 / 59.4 | 4.0 / 4.0 | 2.6 / 2.9 | DuckDB 1.4–1.5x faster |
| top 10 | 76.5 / 76.9 | 5.2 / 5.1 | 4.0 / 3.9 | DuckDB 1.3x faster |
| ingest | 302 / 303 | 115 / 111 | 100 / 90 (load only) | about level |

One thread on each side: OHLCV 32.6 / 32.6 against 65.4 / 66.9; VWAP
24.9 / 25.3 against 10.5 / 10.5; top 10 32.7 / 33.0 against 13.2 / 13.2.

**Stop reason.** The plan's list was exhausted. The stop rule (three kept
changes in a row under 5%) never triggered.

**Not improved.** Bytes per trade (6.50, unchanged; the format was not
touched). Per-core speed on VWAP and top 10 is still about 2.5x behind
DuckDB.

**Not verified.** Real Binance data; any other machine; data larger than
memory; several queries at once; the as-of join against anything; whether a
DuckDB expert could write a faster OHLCV query than the tuned one used here.

**Found along the way, fixed later** (December 22, 2026; tests are in
`crates/query/tests/scan_correctness.rs` unless named):

- `collect_trades` returned whole blocks, so a sub-range query over flushed
  data included trades outside the range. The as-of join did not, but it
  missed a match that lay just before the start of the range.
- OHLCV `open`/`close` followed scan order. If late data was flushed in a
  later segment, a bar that spanned both segments got the wrong open or close.
- A price block that took the f64 fallback path reported exponent 0 while its
  mantissas were at exponent -8. The writer no longer uses that path.
- Memtable batches took the price exponent from the first trade of each
  4,096-row chunk, so 100.25 next to a price with one decimal read as 1002.5.
- The price parser overflowed on fractions of 19 or more digits.
- The comment at the top of `crates/query/src/agg.rs` said the 100M
  rows/s/core target was met. It is not (about 61-80M at one thread).
- `target/` and `bench/tickdb_bench_rs/target/` were tracked in git.
- Not on the original list, and the worst of them: after a crash or a Raft
  log replay, trades that were both in a segment and in the memtable were
  counted twice by OHLCV, VWAP and top N. `docs/DESIGN.md` claimed
  deduplication covered this. It only covered the memtable.

## Format version 2 (2026-12-22)

**Why.** The first measurement on real trades (BTCUSDT, December 15, 2026)
showed 8.03 bytes per trade, more than Parquet's 6.72. All earlier storage
numbers were for synthetic trades.

**What was tried**, in bytes per trade after zstd, on that day. "Divided"
means by the column's greatest common divisor.

| column | version 1 | version 2 | |
|---|---|---|---|
| `ts` | 2.06 | 1.16 | deltas, divided. Delta-of-delta, divided: 1.44 |
| price | 1.11 | 0.74 | deltas, now divided |
| size | 1.64 | 1.09 | now divided |
| side | 0.07 | 0.07 | the same |
| `trade_id` | 3.06 | 0.00 | deltas instead of the ids |

One frame per column costs nothing: it is 0.03 bytes smaller than one frame
for all five.

**Result.** 3.06 bytes per trade on real trades (was 8.03) and 2.74 on
synthetic ones (was 6.50). On the laptop, under load, with the two versions
taking turns: VWAP and top 10 take less than half the time, OHLCV 0.6-0.8 of
it. Against DuckDB, on GitHub's machines: see `docs/BENCHMARKS.md`.
