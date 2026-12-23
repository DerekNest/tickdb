# tickdb

A from-scratch distributed columnar tick-data storage engine in Rust:
custom binary segment format, a columnar query layer, and Raft
replication built and verified by a deterministic simulation harness —
built as a systems-engineering portfolio project, not for production quant
use.

## What's here

- **Custom storage format** (`crates/format`): columnar blocks with zone
  maps, delta and run-length encodings, and a zstd frame per column, so a
  query decompresses only what it reads. A day of real Binance BTCUSDT
  trades takes 3.06 bytes per trade. The smallest Parquet I could make of
  the same trades at the same zstd level takes 3.99, and the one DuckDB
  writes from the CSV 6.72.
- **Storage engine** (`crates/storage`): WAL + memtable + manifest +
  mmap'd segments, and size-tiered compaction. Tests stop a flush and a
  compaction at every step that touches the disk and check that no
  acknowledged trade is lost.
- **Query engine** (`crates/query`): OHLCV resample, VWAP, top-N, and a
  two-pointer as-of join — every kernel checked against a naive reference
  implementation across 50 seeds in differential tests. Overlapping
  segments and replayed writes are merged so that every trade counts once,
  in time order. Queries work on blocks on several threads and merge them in
  block order, so the result does not depend on the thread count. On real
  trades, 1-minute bars take less than half as long as in DuckDB. See the
  table below.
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

See `docs/DESIGN.md` for the full design rationale (why each column is encoded the way it is,
why the WAL fsync policy is structured the way it is, the crash-recovery
correctness argument, the Raft safety-property proofs) and
`docs/BENCHMARKS.md` for benchmark methodology, results, and an honest
accounting of where the implementation falls short of its original
throughput target.

## Benchmarks, in short

All 1,890,915 BTCUSDT trades on Binance on December 15, 2026, on GitHub's
4-core machines. Warm times in milliseconds: the median of 3 runs, each the
median of 10. DuckDB 1.5.4 reads the same trades from Parquet, with the
fastest correct OHLCV SQL I found. You can repeat it with the `Benchmark`
workflow ([the run these numbers are from](https://github.com/DerekNest/tickdb/actions/runs/51248085484)).

| query | tickdb, arm | DuckDB, arm | tickdb, x86 | DuckDB, x86 | |
|---|---|---|---|---|---|
| OHLCV 1-min bars | 12.0 | 24.9 | 15.5 | 35.5 | tickdb 2.1x and 2.3x faster |
| top 10 by volume | 6.6 | 8.3 | 8.7 | 10.6 | tickdb 1.2-1.3x faster |
| VWAP, full range | 7.0 | 7.4 | 9.3 | 9.7 | about even |

tickdb wins the bars because it keeps trades sorted by time and can build
them in one pass, while DuckDB runs a general hash aggregation. On one thread
the picture is less clear: DuckDB is 1.1x faster at VWAP on x86 and level on
top 10. Polars does the VWAP in 7.4 and 7.5 ms, which on x86 beats both.

Until December 22, 2026 this page only had numbers for synthetic trades,
where the first version of the file format came out 20% smaller than Parquet.
On real trades that version was bigger than Parquet (8.03 bytes against
6.72), which is why there is a second version.

Not verified: data larger than memory, many queries at once, and the as-of
join against DuckDB. Methods, storage, single-thread times and older results
are in `docs/BENCHMARKS.md`; every change and the attempts that were dropped
are in `docs/PERF_LOG.md`.

## What this project is (and isn't) trying to demonstrate

This is a systems-engineering portfolio piece: the goal was to build
something with real depth in storage formats, crash recovery, query
execution, and distributed consensus — not to out-perform DuckDB or
compete with a production time-series database. It misses its own original
target of 100M rows/sec/core on most queries. An early claim that it built bars 3x faster
than DuckDB could not be reproduced and was retracted, and a later margin was
corrected after a fault in the benchmark (see `docs/BENCHMARKS.md` and
`docs/PERF_LOG.md`).
