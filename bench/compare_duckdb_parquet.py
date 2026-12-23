#!/usr/bin/env python3
"""
DuckDB / Parquet / Polars comparison for tickdb's benchmark suite (§5).

Runs the same three query shapes as bench/run_tickdb_bench (OHLCV 1-min
bars, VWAP over the full range, top-10 by volume) against the identical
dataset, measuring in-process query latency the same way — no network, no
serialization overhead on either side, so the numbers are directly
comparable.

Each query is reported two ways:
  * first execution (`duckdb_query_*`, `polars_query_*`): the first run in a
    fresh process / fresh connection, including start-up and warm-up costs.
  * warm (`*_warm`): median/min/max of BENCH_REPS further runs (default 10,
    0 skips) on the same connection, same call pattern as the first run.

DuckDB's OHLCV runs two ways: the as-published SQL (first()/last() ORDER BY,
to_timestamp bucketing) and a tuned one (arg_min/arg_max over integer
buckets, `*_tuned`). The tuned result is asserted equal to the published
one (relative tolerance 1e-9) before any warm timing.

The Parquet file the queries read has the columns the way DuckDB reads them
from the CSV (doubles). For storage there is also `parquet_tuned_*`: the same
data as scaled integers in Parquet V2, whose delta encodings suit it. That is
the smallest Parquet I found at the same zstd level tickdb uses.

DuckDB results are materialized as Arrow tables (`to_arrow_table()`), not
Python objects. `.fetchall()` converts every cell into a Python object inside
the timed region (33k bars x 7 columns for OHLCV), which the Rust side being
compared against never pays: it only builds a Vec. The Arrow table keeps the
result columnar, so it is the fair headline number. The `*_warm_fetchall`
lines re-time the same queries with `.fetchall()` (`.fetchone()` for VWAP) as
a footnote showing the cost of Python-object conversion.

Env vars: BENCH_REPS (warm repetitions), DUCKDB_THREADS (SET threads on the
query connection; the value in effect is printed).

Usage:
    python3 bench/compare_duckdb_parquet.py /path/to/binance_aggtrades.csv
"""
import sys
import time
import os
import math
import statistics

import duckdb
import polars as pl

try:
    import pyarrow as pa
except ImportError:
    sys.exit("pyarrow is required (DuckDB results are materialized as Arrow "
             "tables): pip install pyarrow")
try:
    import pytz  # noqa: F401 (DuckDB needs it to return timestamps with a time zone)
except ImportError:
    sys.exit("pytz is required: pip install pytz")


def human_bytes(n):
    for unit in ["B", "KB", "MB", "GB"]:
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"


OHLCV_PUBLISHED_SQL = """
        SELECT
            time_bucket(INTERVAL '1 minute', to_timestamp(ts_ns / 1e9)) AS bucket,
            first(price ORDER BY ts_ns) AS open,
            max(price) AS high,
            min(price) AS low,
            last(price ORDER BY ts_ns) AS close,
            sum(size) AS volume,
            count(*) AS trade_count
        FROM trades
        GROUP BY bucket
        ORDER BY bucket
    """
OHLCV_TUNED_SQL = """
        SELECT ts_ns // 60000000000 AS bucket,
               arg_min(price, ts_ns) AS open, max(price) AS high, min(price) AS low,
               arg_max(price, ts_ns) AS close, sum(size) AS volume, count(*) AS trade_count
        FROM trades GROUP BY bucket ORDER BY bucket
    """
VWAP_SQL = "SELECT sum(price * size) / sum(size) FROM trades"
TOP10_SQL = "SELECT trade_id, size FROM trades ORDER BY size DESC LIMIT 10"


def arrow_query(con, sql):
    """Execute sql and materialize the result as an Arrow table, with no
    Python-object conversion."""
    return con.execute(sql).to_arrow_table()


def report_warm(name, fn, reps, n_rows, suffix="_warm"):
    """Run fn() reps more times; print median/min/max like query_only does."""
    if reps <= 0:
        return
    times = []
    for _ in range(reps):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    med = statistics.median(times)
    print(f"{name}{suffix}: median {med:.4f}s min {min(times):.4f}s max {max(times):.4f}s "
          f"(n={reps}, {n_rows / med:.0f} rows/sec at median)")


def bars_equal(a, b):
    """Same bar count and same (open, high, low, close, volume, trade_count)."""
    if len(a) != len(b):
        return False, f"bar count differs: {len(a)} vs {len(b)}"
    for i, (ra, rb) in enumerate(zip(a, b)):
        for j, (x, y) in enumerate(zip(ra[1:], rb[1:])):
            if not math.isclose(x, y, rel_tol=1e-9, abs_tol=0.0):
                return False, f"bar {i} column {j + 1} differs: {x!r} vs {y!r}"
    return True, ""


def csv_shape(csv_path):
    """Whether a Binance aggTrades file has a header, and how many ns its time
    unit is. Spot files have microseconds since 2025-01-01, before that ms."""
    with open(csv_path) as f:
        first, second = f.readline(), f.readline()
    has_header = not first[0].isdigit()
    ts = (second if has_header else first).split(",")[5]
    return has_header, 1000 if len(ts) >= 16 else 1_000_000


def tuned_parquet_size(con, path, ns_per_unit):
    """Bytes of the smallest Parquet file I found for the same columns at zstd
    level 3: integers without unused decimals, sorted, with V2 encodings."""
    def as_int(column):
        """The column times the smallest power of ten that makes it whole."""
        for digits in range(9):
            scaled = f"round({column} * 1e{digits})"
            if con.execute(f"SELECT bool_and(abs({column} * 1e{digits} - {scaled}) < 1e-4) FROM trades").fetchone()[0]:
                return f"{scaled}::BIGINT AS {column}"
        raise ValueError(f"{column} has more than 8 decimals")

    try:
        con.execute(f"""
            COPY (SELECT trade_id, {as_int("price")}, {as_int("size")},
                         ts_ns // {ns_per_unit} AS ts, is_buyer_maker
                  FROM trades ORDER BY ts_ns, trade_id)
            TO '{path}' (FORMAT PARQUET, COMPRESSION ZSTD, PARQUET_VERSION V2)""")
        return os.path.getsize(path)
    finally:
        if os.path.exists(path):
            os.remove(path)


def main():
    if len(sys.argv) < 2:
        print("usage: compare_duckdb_parquet.py <csv_path>", file=sys.stderr)
        sys.exit(1)

    csv_path = sys.argv[1]
    reps = int(os.environ.get("BENCH_REPS", "10"))
    print(f"# DuckDB / Parquet / Polars comparison")
    print(f"csv: {csv_path}")
    print(f"duckdb_version: {duckdb.__version__}")
    print(f"polars_version: {pl.__version__}")
    print(f"pyarrow_version: {pa.__version__}")
    print()

    # ── DuckDB: load CSV, write Parquet, measure both ──────────────────────
    con = duckdb.connect(":memory:")

    has_header, ns_per_unit = csv_shape(csv_path)
    t0 = time.perf_counter()
    con.execute(f"""
        CREATE TABLE trades AS
        SELECT
            trade_id,
            price,
            size,
            ts * {ns_per_unit} AS ts_ns,
            is_buyer_maker
        FROM read_csv_auto('{csv_path}', header = {has_header}, names = [
            'trade_id', 'price', 'size', 'first_id', 'last_id', 'ts', 'is_buyer_maker'])
    """)
    load_elapsed = time.perf_counter() - t0
    n_rows = con.execute("SELECT count(*) FROM trades").fetchone()[0]
    print(f"rows: {n_rows}")
    print(f"duckdb_csv_load: {load_elapsed:.2f}s ({n_rows / load_elapsed:.0f} rows/sec)")

    parquet_path = csv_path.replace(".csv", ".parquet")
    t0 = time.perf_counter()
    con.execute(f"COPY trades TO '{parquet_path}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    parquet_write_elapsed = time.perf_counter() - t0
    parquet_size = os.path.getsize(parquet_path)
    bytes_per_trade = parquet_size / n_rows
    print(f"duckdb_parquet_write: {parquet_write_elapsed:.2f}s")
    both = load_elapsed + parquet_write_elapsed
    print(f"duckdb_csv_load_plus_parquet_write: {both:.2f}s ({n_rows / both:.0f} rows/sec)")
    print(f"parquet_on_disk_bytes: {parquet_size} ({human_bytes(parquet_size)})")
    print(f"parquet_bytes_per_trade: {bytes_per_trade:.2f}")
    tuned = tuned_parquet_size(con, csv_path + ".tuned.parquet", ns_per_unit)
    print(f"parquet_tuned_on_disk_bytes: {tuned} ({human_bytes(tuned)})")
    print(f"parquet_tuned_bytes_per_trade: {tuned / n_rows:.2f}")
    print()

    try:
        run_queries(parquet_path, n_rows, reps)
    finally:
        if os.path.exists(parquet_path):
            os.remove(parquet_path)


def run_queries(parquet_path, n_rows, reps):
    # Re-open fresh against the Parquet file for query timing, so DuckDB's
    # query path (not an in-memory table already warm from the load above)
    # is what gets measured — the fairer comparison to tickdb's on-disk
    # mmap'd segment reads.
    con2 = duckdb.connect(":memory:")
    con2.execute(f"CREATE VIEW trades AS SELECT * FROM read_parquet('{parquet_path}')")
    threads_env = os.environ.get("DUCKDB_THREADS")
    if threads_env:
        con2.execute(f"SET threads={int(threads_env)}")
    threads_in_effect = con2.execute("SELECT current_setting('threads')").fetchone()[0]
    print(f"duckdb_threads: {threads_in_effect}")
    print("duckdb_result_format: arrow")
    print()

    # ── Query: OHLCV 1-minute bars ──────────────────────────────────────────
    t0 = time.perf_counter()
    bars_tbl = arrow_query(con2, OHLCV_PUBLISHED_SQL)
    elapsed = time.perf_counter() - t0
    print(f"duckdb_query_ohlcv_1min: {elapsed:.4f}s ({bars_tbl.num_rows} bars, {n_rows / elapsed:.0f} rows/sec)")

    # ── Query: VWAP over full range ─────────────────────────────────────────
    t0 = time.perf_counter()
    vwap_tbl = arrow_query(con2, VWAP_SQL)
    elapsed = time.perf_counter() - t0
    vwap = vwap_tbl.column(0)[0].as_py()
    print(f"duckdb_query_vwap_full_range: {elapsed:.4f}s (result={vwap}, {n_rows / elapsed:.0f} rows/sec)")

    # ── Query: Top-10 by volume (size) ──────────────────────────────────────
    t0 = time.perf_counter()
    top_tbl = arrow_query(con2, TOP10_SQL)
    elapsed = time.perf_counter() - t0
    print(f"duckdb_query_top10_by_volume: {elapsed:.4f}s ({top_tbl.num_rows} results, {n_rows / elapsed:.0f} rows/sec)")

    # ── Query: OHLCV 1-minute bars, tuned SQL (arg_min/arg_max, integer buckets) ──
    t0 = time.perf_counter()
    bars_tuned_tbl = arrow_query(con2, OHLCV_TUNED_SQL)
    elapsed = time.perf_counter() - t0
    print(f"duckdb_query_ohlcv_1min_tuned: {elapsed:.4f}s ({bars_tuned_tbl.num_rows} bars, {n_rows / elapsed:.0f} rows/sec)")
    # Untimed: Python rows for the equality check only.
    bars = con2.execute(OHLCV_PUBLISHED_SQL).fetchall()
    bars_tuned = con2.execute(OHLCV_TUNED_SQL).fetchall()
    ok, why = bars_equal(bars, bars_tuned)
    if not ok:
        print(f"ERROR: tuned OHLCV result differs from published OHLCV: {why}", file=sys.stderr)
        sys.exit(1)
    print()

    # ── Polars (lazy, scanning the same Parquet file) ───────────────────────
    t0 = time.perf_counter()
    lf = pl.scan_parquet(parquet_path)
    vwap_pl = (
        lf.select(
            (pl.col("price") * pl.col("size")).sum().alias("pv"),
            pl.col("size").sum().alias("v"),
        )
        .collect()
    )
    vwap_result = vwap_pl["pv"][0] / vwap_pl["v"][0]
    elapsed = time.perf_counter() - t0
    print(f"polars_query_vwap_full_range: {elapsed:.4f}s (result={vwap_result}, {n_rows / elapsed:.0f} rows/sec)")
    print()

    # ── Warm repetitions (same connection / same call pattern as first runs) ──
    report_warm("duckdb_query_ohlcv_1min", lambda: arrow_query(con2, OHLCV_PUBLISHED_SQL), reps, n_rows)
    report_warm("duckdb_query_ohlcv_1min_tuned", lambda: arrow_query(con2, OHLCV_TUNED_SQL), reps, n_rows)
    report_warm("duckdb_query_vwap_full_range", lambda: arrow_query(con2, VWAP_SQL), reps, n_rows)
    report_warm("duckdb_query_top10_by_volume", lambda: arrow_query(con2, TOP10_SQL), reps, n_rows)

    # Footnote: same queries with Python-object conversion in the timed region.
    fa = "_warm_fetchall"
    report_warm("duckdb_query_ohlcv_1min", lambda: con2.execute(OHLCV_PUBLISHED_SQL).fetchall(), reps, n_rows, fa)
    report_warm("duckdb_query_ohlcv_1min_tuned", lambda: con2.execute(OHLCV_TUNED_SQL).fetchall(), reps, n_rows, fa)
    report_warm("duckdb_query_vwap_full_range", lambda: con2.execute(VWAP_SQL).fetchone(), reps, n_rows, fa)
    report_warm("duckdb_query_top10_by_volume", lambda: con2.execute(TOP10_SQL).fetchall(), reps, n_rows, fa)

    def polars_vwap():
        lf = pl.scan_parquet(parquet_path)
        r = lf.select(
            (pl.col("price") * pl.col("size")).sum().alias("pv"),
            pl.col("size").sum().alias("v"),
        ).collect()
        return r["pv"][0] / r["v"][0]

    report_warm("polars_query_vwap_full_range", polars_vwap, reps, n_rows)



if __name__ == "__main__":
    main()
