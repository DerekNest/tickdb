# tickdb

A from-scratch distributed columnar tick-data storage engine in Rust:
custom binary segment format, a columnar query layer, and Raft
replication built and verified by a deterministic simulation harness —
built as a systems-engineering portfolio project, not for production quant
use.

## What's here

- **Custom storage format** (`crates/format`): delta-of-delta timestamp
  encoding, delta+zigzag price encoding, RLE for aggressor side, zstd
  block compression. ~6.5 bytes/trade on synthetic data (~20% smaller than
  Zstd-compressed Parquet on the same data — see `docs/BENCHMARKS.md`).
- **Storage engine** (`crates/storage`): WAL + memtable + manifest +
  mmap'd segments, with a proven crash-recovery argument and size-tiered
  compaction.
- **Query engine** (`crates/query`): OHLCV resample, VWAP, top-N, and a
  two-pointer as-of join — every kernel checked against a naive reference
  implementation across 50 seeds in differential tests. Overlapping
  segments and replayed writes are merged so that every trade counts once,
  in time order. Queries decode only
  the columns they read and work on blocks on several threads, merged in
  block order so the result does not depend on the thread count. On one
  synthetic 2,000,000-trade dataset, on one laptop, OHLCV 1-minute bars run
  about 2.3x faster than DuckDB's tuned SQL, while DuckDB is faster on VWAP
  (about 1.4-1.5x) and top-10 by volume (about 1.3x). See the table below.
- **Raft consensus** (`crates/raft`, `crates/sim`): an I/O-free
  `RaftNode::step` state machine, log compaction with leader-installed
  snapshots, and a deterministic simulation harness that ran **1,000
  seeds of full fault injection (drop/delay/duplicate/partition/crash)
  with zero invariant violations**.
- **HTTP + real TCP transport** (`crates/server`): axum HTTP API with
  Arrow IPC streaming responses, and a real multi-node Raft transport
  (chunked snapshot transfer, TCP framing) verified against a genuine
  3-process cluster on localhost and, in CI, a 3-node Docker Compose
  cluster whose leader is killed and restarted — not just the simulator.

## Architecture

```mermaid
graph TB
    subgraph server["crates/server"]
        HTTP["axum HTTP/1.1<br/>Arrow IPC streaming"]
        Transport["Raft transport<br/>(tokio TCP, chunked snapshots)"]
    end

    subgraph query["crates/query"]
        ColumnBatch["ColumnBatch pipeline"]
        Kernels["OHLCV · VWAP · top-N · as-of join"]
    end

    subgraph raftcrate["crates/raft"]
        StateMachine["I/O-free RaftNode::step"]
    end

    subgraph sim["crates/sim"]
        Harness["Deterministic simulation<br/>1000-seed fault injection"]
    end

    subgraph storage["crates/storage"]
        Engine["Engine"]
        WAL["WAL"]
        Memtable["Memtable"]
        Manifest["Manifest"]
        MmapSegment["MmapSegment"]
    end

    subgraph format["crates/format"]
        Codecs["varint · dod · dz · rle · dict · segment<br/>(pure, no I/O, no unsafe outside mmap.rs)"]
    end

    HTTP --> ColumnBatch
    Transport --> StateMachine
    StateMachine -.seeded, deterministic.-> Harness
    ColumnBatch --> Kernels
    Kernels --> Engine
    Engine --> WAL
    Engine --> Memtable
    Engine --> Manifest
    Engine --> MmapSegment
    WAL --> Codecs
    MmapSegment --> Codecs
```

**Dependency rule**: `format ← storage ← query ← server`. `raft` and `sim`
depend on neither `storage` nor `query` — they only exchange `Vec<u8>` log
payloads, which is what keeps the consensus core testable in complete
isolation from the storage engine it eventually drives.

## Quick start

```bash
# build everything
cargo build --workspace --release

# single-node: ingest a CSV and run the HTTP server
cargo run -p cli --release -- ingest --data-dir ./data --symbol BTCUSDT --csv trades.csv
cargo run -p server --release -- --data-dir ./data --port 8080

# multi-node (Raft): see docker-compose.yml, or run 3 processes directly —
# docs/DESIGN.md's Phase 3 section has the full command lines.
```

## Testing this yourself

```bash
cargo test --workspace
cargo test -p sim --test campaign chaos_campaign_1000_seeds --release  # ~3 min
./bench/chaos_demo.sh   # needs docker, jq and python3 with pyarrow
```

See `docs/DESIGN.md` for the full design rationale (why delta-of-delta,
why the WAL fsync policy is structured the way it is, the crash-recovery
correctness argument, the Raft safety-property proofs) and
`docs/BENCHMARKS.md` for benchmark methodology, results, and an honest
accounting of where the implementation falls short of its original
throughput target.

## Benchmarks, in short

2,000,000 synthetic trades, one machine (MacBook Air, Apple M5, 10 cores,
16 GB), two runs, commit `76818f0`, warm times in milliseconds (median of 10
executions in one process). DuckDB 1.5.4 with 10 threads, results
materialized as Arrow tables, OHLCV with the fastest correct SQL I found.

| query | tickdb | DuckDB | |
|---|---|---|---|
| OHLCV 1-min bars | 6.8 / 6.8 | 15.7 / 15.7 | tickdb about 2.3x faster |
| VWAP, full range | 4.0 / 4.0 | 2.6 / 2.9 | DuckDB about 1.4-1.5x faster |
| top 10 by volume | 5.2 / 5.1 | 4.0 / 3.9 | DuckDB about 1.3x faster |

Per core (one thread each) DuckDB is still about 2.4x faster on VWAP and
about 2.5x on top 10, and tickdb about 2x faster on OHLCV. tickdb wins OHLCV
because trades are stored sorted by time, so bars take one cheap pass, while
DuckDB runs a general hash aggregation. DuckDB wins VWAP and top 10 because
it reads fixed-width Parquet pages, while tickdb walks varints and has to
decompress all five columns of a block. Storage is unchanged at 6.5
bytes/trade, about 20% smaller than Parquet+Zstd. Ingest of the CSV is
about 17-18M rows/s, close to DuckDB's CSV load into memory, though the two
do different work.

Before this work the same queries took 98 ms (OHLCV), 59 ms (VWAP) and 77 ms
(top 10) on one thread, and DuckDB won all three. Not verified: real Binance
data, other machines, larger-than-memory data, the as-of join against DuckDB,
and concurrent queries. Methods, caveats, the single-thread table and how to
reproduce are in `docs/BENCHMARKS.md`; every change and the attempts that
were dropped are in `docs/PERF_LOG.md`.

## What this project is (and isn't) trying to demonstrate

This is a systems-engineering portfolio piece: the goal was to build
something with real depth in storage formats, crash recovery, query
execution, and distributed consensus — not to out-perform DuckDB or
compete with a production time-series database. `docs/BENCHMARKS.md` is
explicit about the results on one machine and one synthetic dataset:
tickdb is about 20% smaller than Zstd-compressed Parquet, faster than
DuckDB on OHLCV 1-minute bars (about 2.3x at 10 threads), and slower than
DuckDB on VWAP and top-10 by volume (about 1.3-1.5x at 10 threads, about
2.4-2.5x per core). It also misses its own original target of 100M
rows/sec/core: at one thread it does about 61M, 80M and 61M rows/sec on
OHLCV, VWAP and top 10. Options that would help VWAP and top 10 further need
an on-disk format change and are listed in `docs/PERF_PLAN.md` section 6,
not done. An earlier claim that tickdb was about 3x faster on OHLCV was
retracted after it could not be reproduced, and a later margin was
corrected after a harness fault (see `docs/BENCHMARKS.md` and
`docs/PERF_LOG.md`). As-of join throughput was never benchmarked against
DuckDB, so no comparison is claimed either way — reported as measured, not
adjusted to flatter the result.
