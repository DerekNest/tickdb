#!/usr/bin/env bash
#
# Full benchmark suite (§5): tickdb vs DuckDB / Parquet / Polars, same
# dataset on both sides for a rigorous comparison.
#
# Usage:
#   ./bench/run_benchmarks.sh <csv_path> [symbol]
#
# Output: a machine block, then for every query on both sides a "first" line
# (first execution in a fresh process, includes warm-up) and a "_warm" line
# (median/min/max of BENCH_REPS further runs, default 10; 0 skips them).
# DuckDB also gets a "_tuned" OHLCV (arg_min/arg_max) next to the published
# one. DUCKDB_THREADS=<n> pins DuckDB's thread count.
#   BENCH_REPS=20 ./bench/run_benchmarks.sh <csv_path> [symbol]
#
# For real numbers, first fetch real Binance data:
#   ./bench/download.sh
#   ./bench/run_benchmarks.sh bench/data/BTCUSDT-aggTrades-<date>.csv BTCUSDT
#
# Or on synthetic data for a quick check:
#   python3 bench/gen_synthetic.py 2000000 42 > /tmp/bench.csv
#   ./bench/run_benchmarks.sh /tmp/bench.csv BTCUSDT

set -euo pipefail

CSV_PATH="${1:?usage: run_benchmarks.sh <csv_path> [symbol]}"
SYMBOL="${2:-BTCUSDT}"
DATA_DIR=$(mktemp -d)

log() { printf '\033[1;36m[bench]\033[0m %s\n' "$*"; }

trap 'rm -rf "$DATA_DIR"' EXIT

if [ "$(uname -s)" = "Darwin" ]; then
    CHIP=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || true)
    CORES=$(sysctl -n hw.ncpu 2>/dev/null || true)
    RAM_GB=$(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1073741824 ))
    OS_VER="macOS $(sw_vers -productVersion 2>/dev/null || true)"
else
    CHIP=$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | sed 's/^ *//' || true)
    CORES=$(nproc 2>/dev/null || true)
    RAM_GB=$(( $(awk '/MemTotal/ {print $2}' /proc/meminfo 2>/dev/null || echo 0) / 1048576 ))
    OS_VER=$(uname -sr 2>/dev/null || true)
fi
RUSTC_VER=$(command -v rustc >/dev/null 2>&1 && rustc --version 2>/dev/null || echo "rustc not found")
log "machine: chip=${CHIP:-unknown}, logical_cores=${CORES:-unknown}, ram=${RAM_GB}GB, os=${OS_VER:-unknown}, ${RUSTC_VER}"
log ""

log "dataset: $CSV_PATH ($(wc -l < "$CSV_PATH") lines including header)"
log ""

log "── tickdb: ingest via the real CLI ──"
cargo run -p cli --release -- ingest \
    --data-dir "$DATA_DIR" --symbol "$SYMBOL" --csv "$CSV_PATH" --fsync never

log ""
log "── tickdb: query kernels (same on-disk data) ──"
cargo run --manifest-path bench/tickdb_bench_rs/Cargo.toml --release --bin query_only -- "$DATA_DIR" "$SYMBOL"

log ""
log "── DuckDB / Parquet / Polars (same CSV) ──"
python3 bench/compare_duckdb_parquet.py "$CSV_PATH"

log ""
log "done."
