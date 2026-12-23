# tickdb — Design Notes

Incrementally updated. Each milestone appends its section.

---

## Architecture overview

```
                  ┌─────────────────────────────────────────────┐
                  │               crates/server                  │
                  │  axum HTTP/1.1  │  Raft transport (tokio TCP)│
                  └────────┬────────┴──────────────┬────────────┘
                           │                       │
              ┌────────────▼──────────┐   ┌────────▼───────────┐
              │    crates/query       │   │    crates/raft      │
              │  ColumnBatch pipeline │   │  I/O-free state     │
              │  OHLCV / VWAP / asof  │   │  machine + sim      │
              └────────────┬──────────┘   └────────────────────┘
                           │
              ┌────────────▼──────────────────────────────────┐
              │              crates/storage                    │
              │  Engine  WAL  Memtable  Manifest  MmapSegment  │
              └────────────┬──────────────────────────────────┘
                           │
              ┌────────────▼──────────────────────────────────┐
              │              crates/format                     │
              │  varint · dod · dz · rle · dict · segment      │
              │  (pure, no I/O policy, no unsafe)              │
              └───────────────────────────────────────────────┘
```

**Dependency rule:** format ← storage ← query ← server. `raft` and `sim` have zero deps on storage/query — they only exchange `Vec<u8>` log entry payloads.

---

## Phase 1 — Storage engine

### Encoding choices

The layout is in `docs/FORMAT.md`. The numbers here are from one real day,
Binance BTCUSDT aggTrades of December 15, 2026 (1,890,915 trades), after
zstd. The choices were first made on synthetic data and version 1 of the
format; several did not survive the real data, and version 2 (December 22,
2026) replaced them.

**Why does every column store a unit?**

Binance sends times in microseconds and prices and sizes with eight decimals. BTCUSDT uses two decimals for prices and five for sizes. Version 1 stored all the unused digits, so a one-cent move was a delta of 1,000,000 and took three bytes. zstd cannot recover that from varints. Version 2 divides each column by its greatest common divisor first, and stores the divisor once per block.

**Why plain deltas for timestamps, and not delta-of-delta?**

Version 1 used delta-of-delta, which is right for ticks at a steady rate: the gaps are equal and their differences are zero. Real trades come in bursts. One gap says little about the next, and the difference of two gaps is noisier than either. On the real day delta-of-delta takes 1.44 bytes per timestamp and plain deltas take 1.16.

An earlier version of this document said delta-of-delta took about 1.1 bytes on BTCUSDT and was within 15% of Gorilla's bit-packing. Neither had been measured on real data.

**Why delta + zigzag for prices?**

Consecutive prices are close or equal. Zigzag turns a small move in either direction into a small unsigned number, which takes one or two bytes instead of eight.

**Why no deltas for sizes?**

Trade sizes are erratic: [100, 10000, 1, 500000, 25]. Deltas of this sequence are larger-magnitude than the raw values, so delta encoding actively hurts. Plain LEB128 exploits the size skew (most trades are small) without making large trades worse.

**Why deltas for trade ids?**

They count up by one within a symbol, so the deltas are a run of ones and compress to almost nothing. Version 1 stored the ids themselves.

**Why RLE for side?**

An order that sweeps several price levels leaves several trades on the same side, so sides come in runs. On the real day a run is 12 trades long on average (the median is 2), and 38% of all trades are in runs of 50 or more. A run of 50 takes 2 bytes.

**Why compress each column by itself?**

In version 1 the five columns of a block shared one zstd frame, so a VWAP had to decompress timestamps, sides and trade ids to throw them away. With a frame per column a query decompresses what it reads. Queries take roughly half the time they did (`docs/BENCHMARKS.md`).

### WAL durability model

Three fsync policies (§2.3):
- `EveryWrite`: fsync inside `ingest()` before returning. Acked writes survive SIGKILL + power loss. Throughput limited by disk latency (~100–500 µs per fsync on NVMe).
- `EveryNMs(50)`: default. A write syncs the file if the last sync was at least 50 ms ago. A power failure can lose the writes since the last sync, which were already acknowledged. There is no timer: if writes stop, the last ones are synced by the next write or a flush, or when the OS writes the file out. A crash of the process alone loses nothing.
- `Never`: test use only.

Flush triggers (§2.3): memtable ≥ 256 MiB **or** WAL ≥ 1 GiB — whichever comes first.

### Segment immutability and mmap

Segments are write-once: once atomically renamed into place, they are never modified. This makes `mmap` safe — the kernel can serve reads directly from page cache without copy. The unsafe invariant: `MmapSegment` holds both the `Mmap` and the `File` alive so the mapping remains valid even after compaction unlinks the path (`mmap.rs` contains the full safety argument).

### Crash-recovery correctness argument

The rule: a trade that `ingest()` accepted is at every moment in the WAL, or in a segment that the manifest lists, or both.

- *Files.* The manifest, the symbol table and the segments are written to a temporary file, synced, renamed into place, and the directory is synced (`files.rs`). So each of them is the old version or the new one, never a part.
- *Flush.* The segment is written, then registered in the manifest, and only then are the memtable and the WAL emptied. A flush that stops or fails before that leaves all rows where they were.
- *Compaction.* One save of the manifest swaps the old segments for the merged one. The old files are deleted after that.
- *WAL.* A crash can only damage the end of the log, because each append starts after the last good record. On opening, what is left of an unfinished record is cut off, so that the next append follows a good record. If a good record comes after a bad one, the file was damaged in some other way, and opening it is an error. After an append that failed, for example because the disk was full, the WAL takes no more writes until it was emptied or opened again.

On restart the engine loads the manifest, opens its segments and puts the WAL's batches into a new memtable. A batch can now be in the memtable and in a segment. Nothing removes the second copy on disk until a compaction, so queries do: where the time ranges of blocks or of the memtable overlap, `Engine::scan_units` returns them as one unit, merged in `(ts, trade_id)` order with each trade once. Blocks that overlap nothing, the usual case, skip the merge.

What can be lost: a batch whose `ingest()` had not returned, and with a policy other than `EveryWrite` the writes since the last sync if the machine loses power.

The tests stop a flush and a compaction at every step that touches the disk, and cut, zero and change the last WAL record at every byte.

**Bugs found here on December 22, 2026.** All of them were older. The earlier crash tests missed the first three because they only ever stopped between two operations:

- What a crash left of a WAL record stayed in the file, and new records went after it. The next start failed, and the acknowledged writes behind the bad record could not be read.
- Compaction saved the manifest twice, first without the old segments and then with the new one. A crash in between lost the whole date.
- A flush emptied the memtable first. If writing the segment failed, the next flush that worked emptied the WAL as well, and the rows were gone.
- Trades were deduplicated by `trade_id` alone, so a source that starts its ids again lost trades. The key is `(ts, trade_id)` now, as it already was in queries.
- A symbol name over 65,535 bytes was written with a wrong length, and the database did not open again.
- After a crash between a flush and emptying the WAL, trades were counted twice.

### Compaction (Phase 1.5 — milestone 4)

Size-tiered: `Engine::maybe_compact` (`POST /admin/compact`, not automatic), when a date partition exceeds 8 segments, performs a k-way merge (by symbol, ts, trade_id) into a single generation-N+1 segment. One save of the manifest swaps the old segments for it, then their files are deleted. Readers holding `Arc<MmapSegment>` continue reading safely — the OS keeps the inode alive until the last Arc drops.

---

## Phase 2 — Query engine (milestones 5–6)

Pull-based `ColumnBatch` pipeline (`crates/query`), operating directly on
the same batches `MmapSegment::scan` yields — no intermediate row
materialization between storage and query layers.

**How a query runs now.** This describes the query path after the
performance work of December 2026; the measurements and reasons for each
step are in `docs/PERF_LOG.md`, and the profile that motivated it is in
`docs/PERF_PLAN.md`.

- *Lazy decode.* The scan (`Engine::scan_units`) gives each kernel a `RawBlock`
  (checksummed and decompressed, nothing decoded) and the kernel decodes
  only the columns it reads. VWAP decodes price and size. OHLCV decodes ts,
  price and size. Top-N decodes size, and ts and trade_id only for a block
  with a row that could make the list. A block whose zone map lies inside
  the query range needs no ts check. Since format version 2 each column is
  its own zstd frame, so the others are not decompressed either.
- *Per-block partial results on several threads.* The query lists the blocks
  it must visit and worker threads take block numbers from a shared counter
  (`std::thread::scope`, no new dependency). Each worker turns its block into
  a partial result: a sum and a volume for VWAP, the block's bars for OHLCV,
  the block's own top N for top-N. The calling thread merges the partials in
  block order, so one thread and ten do the same arithmetic in the same
  order and the result does not depend on the thread count (tests compare
  bit for bit at 1, 2, 3 and 8 threads). `Db::with_threads` sets the
  count (the benchmark binary reads `TICKDB_QUERY_THREADS` and passes it in). VWAP is a sum of per-block subtotals,
  so its last digits differ from a single running sum.
- *Batch varint decode.* The varint columns are read 8 bytes at a time: 8
  one-byte values are taken in one step, otherwise one bit operation finds
  where the next value ends. Values longer than 8 bytes and the end of a
  column go through the original scalar decoder, so errors come from the
  same code as before. No `unsafe`.
- *One-shot zstd decompression* into a buffer sized from the block's row
  count, capped so a corrupt footer cannot make the reader over-allocate.

Segment writing (flush) and CSV parsing for ingest use the same ordered
parallel map, with file order decided on one thread so the segment bytes
are identical to the serial writer's.

**OHLCV** (`agg.rs::ohlcv`): accumulates into a `BTreeMap<i64, Bar>` keyed
by bucket start timestamp. Within a block, rows arrive in time order, so the
bar being built lives in local variables with its bucket's first and last
timestamp; a row inside that interval updates it with two comparisons, and
only a row outside it ends the run, merges the finished bar into the map
once and does the bucket arithmetic for the next one. Correctness does not
depend on the order: an out-of-order row just ends the run early, and a test
with shuffled rows checks the result equals row-at-a-time processing. The
map is still the sparse one described next. It was originally a densely
pre-allocated `Vec<Option<Bar>>` indexed by bucket number — correct and
fast for a sane query (a day of 1-minute bars = 1,440 slots), but capable of
a catastrophic allocation for a broad, sparse range with a small interval
(`.range(i64::MIN, i64::MAX).bars(Interval::Sec1)` tried to allocate
~22GB). Found via the benchmark suite (§5, `docs/BENCHMARKS.md`) and fixed
by switching to the sparse map: memory now scales with the number of buckets
the *data* touches, not the query's nominal span. A related `i64` overflow in
the bucket-timestamp arithmetic (`ts - range_start` overflowing when
`range_start = i64::MIN`) was caught by the same test run and fixed with
widened `i128` intermediates. Both are now regression-guarded by dedicated
differential tests. With several threads each block's bars are held until
the merge (about 126 MB for 1-second bars over the benchmark data).

**As-of join** (`asof.rs::asof_join`): two-pointer merge over two
ts-sorted streams, O(|left| + |right|). The pointer invariant ("`right[rp]`
is the most recent right row with `ts ≤ left[lp].ts`") is proven in the
function's doc comment and verified against an O(n×m) naive reference in
differential tests across 50 seeds.

**Top-N by volume** (`agg.rs::top_n_by_volume`): fixed-size min-heap of
size N, so memory is O(N) regardless of range size. Once the heap is full,
each row's size is first compared with the current Nth-place volume held in
a local variable, and only a row that would stay in the list touches the
heap (a row of equal volume only if its timestamp is earlier). Workers share
a lower bound on the final Nth-place volume so they can skip decoding blocks
with no candidate, and each block's own top N is merged in block order.
`TopNEntry`'s `Ord` impl is intentionally "backwards" (smaller volume =
"greater") so a plain `BinaryHeap<TopNEntry>` — not
`BinaryHeap<Reverse<TopNEntry>>` — pops the smallest-volume entry for
eviction; the differential tests caught a double-reversal bug here early
(§ tool-use notes) where the initial `Reverse`-wrapped version evicted the
*largest* volume instead.

Every kernel above is checked against a naive, obviously-correct reference
implementation over 50 seeds via `crates/query/tests/differential.rs` —
this is the primary correctness argument for the whole query layer, not
just spot-checked examples.

---

## Phase 3 — Raft (milestones 7–9)

Core design principle: `RaftNode::step(&mut self, event, now) -> Vec<Effect>`
(`crates/raft`) is pure — no I/O, no real clock reads, no real randomness
internally except a seeded RNG for election jitter. All nondeterminism is
injected: time via `now: Instant`, network via `Event::Message`, storage
via `Effect::Persist`/`Effect::ApplyCommitted`. This is what makes
`crates/sim`'s deterministic simulation possible: a single `u64` seed
determines an entire run (node election jitter, network fault timing,
fault-injection scheduling), so any invariant violation is reproducible
exactly by re-running that seed.

**Milestone 7 — core state machine**: leader election (150–300ms
randomized timeout, 50ms heartbeat), log replication with the standard
conflict-truncation rule, and the no-op-entry-on-leadership trick (a new
leader appends an empty entry in its own term so prior-term entries become
committable without waiting for a client write — required for the
"only commit current-term entries via the majority rule" safety property).

**Milestone 8 — deterministic simulation** (`crates/sim`): a virtual
network (drop/delay/duplicate/partition) and virtual cluster driver, both
seeded from one top-level `u64`. Four invariants checked every tick:
election safety, log matching, state machine safety, and bounded liveness
(a leader must commit a new entry within 10 simulated seconds of faults
settling — but only when there's genuinely an outstanding proposal; an idle
cluster with nothing proposed is never a "liveness violation", a
distinction the harness got wrong on the first pass and was corrected
after a failing test surfaced it). **1,000 seeds, full fault injection,
zero violations** — the primary correctness evidence for the consensus
layer under adversarial conditions, not just the happy path.

State-machine-safety checking required a real fix along the way: `RaftNode`
correctly treats `last_applied` as volatile (never persisted), so a
restarted node legitimately *re-emits* `ApplyCommitted` for entries it
already applied before crashing — expected at-least-once delivery, since
the real storage engine returns every `(ts, trade_id)` once, however often
it was ingested.
The simulation's first-draft safety check compared applied sequences by
raw position and flagged this redelivery as a false divergence; it was
rewritten to compare by each entry's log *index* instead, which correctly
tolerates redelivery while still catching a genuine same-index
disagreement.

**Milestone 9 — log compaction, snapshots, and real transport**:
`RaftNode::compact_log` truncates the log up to a committed index,
recording a `(snapshot_index, snapshot_term)` boundary; a leader whose
peer's `next_index` falls at or below that boundary sends
`Message::InstallSnapshot` instead of an impossible `AppendEntries`. The
snapshot payload — a bundle of the storage engine's manifest and every
referenced segment file (`crates/server/src/snapshot_bundle.rs`) — is
opaque to Raft itself; the real TCP transport
(`crates/server/src/raft_transport.rs`) splits it into ≤1MiB chunks for the
wire and reassembles them before handing a complete `InstallSnapshot` back
up to the state machine, which never knows chunking happened.

The HTTP layer (`crates/server/src/raft_runtime.rs`) wires `POST /ingest`
to `RaftHandle::propose` when running in multi-node mode: a follower
returns `409 Conflict` with a `leader_hint`, a leader's accepted proposal
resolves once it commits. If the leader loses leadership first and another
leader's entry takes that place in the log, the client gets `409` as well
and can send the write again. (Until December 22, 2026 a pending write was
matched to the log by index only, so in that case the client was told the
write had committed when it was lost. The simulator could not find this: it
drives `RaftNode`, and the mistake was in the server code around it. A
Docker test that compared the nodes' data with what was sent did.)

CI runs `bench/chaos_demo.sh` on every pull request: it starts three
containers, writes, kills the leader's container, restarts it, and compares
the trades, VWAP and bars of all three nodes with the data that was sent.

Each node keeps its Raft state in two files (`crates/server/src/raft_store.rs`):
`hardstate.json` for the term, vote and snapshot boundary, and `raft.log`,
where new entries are appended and synced. Until December 22, 2026 the whole
log was one JSON file, rewritten for every write. On a busy laptop the
leader fell behind its own heartbeats at 36,000 to 96,000 trades, depending
on the run, and ingest stopped. With the append-only log, batches of 2,000
trades took 23-47 ms each from the first to past 362,000 trades, where the
test ended.

Known limit: the server still never calls `compact_log`. The log stays in
memory, grows with everything ever ingested and is replayed into storage
when a node restarts. Single-node mode has no Raft log and is not affected.

Verified against a genuine 3-process cluster
(not just the simulator) over real TCP sockets on localhost: election
completes, a `POST /ingest` on the leader replicates and lands in every
node's independent storage engine, and a follower correctly redirects.

---

## Phase 4 — Benchmarks (milestone 10)

See `docs/BENCHMARKS.md` for the full methodology and results, and
`docs/PERF_LOG.md` for each performance change in order, including the ones
not kept.

With format version 2, on 1,890,915 real BTCUSDT trades and GitHub's 4-core
machines: 1-minute bars are 2.1x (arm) and 2.3x (x86) faster than DuckDB,
top 10 by volume 1.2-1.3x faster, and VWAP about even. A trade takes 3.06
bytes, against 3.99 in the smallest Parquet found at the same zstd level and
6.72 in the Parquet DuckDB writes from the CSV.

The rest of this section is about version 1, on one machine (MacBook Air,
Apple M5, 10 cores) and one synthetic 2,000,000-trade dataset, two runs, warm
times at 10 threads on both sides:

- tickdb took 6.50 bytes/trade against 8.13 for Zstd-compressed Parquet. On
  real trades version 1 took 8.03 and lost to Parquet's 6.72.
- OHLCV 1-minute bars: tickdb 6.8 ms against DuckDB's 15.7 ms with its
  tuned SQL (about 2.3x faster). Trades are stored sorted by time, so bars
  take one pass with a few comparisons per row, while DuckDB runs a general
  hash aggregation that cannot assume the file is sorted. This is a result
  for this query on this dataset against the fastest correct DuckDB SQL
  found, not a general claim.
- VWAP: DuckDB is about 1.4-1.5x faster (4.0 ms against 2.6-2.9 ms). Top-N:
  DuckDB is about 1.3x faster (5.1-5.2 ms against 3.9-4.0 ms). Limited to
  one thread each, DuckDB is about 2.4x and 2.5x faster, so tickdb closes
  much of the gap by scaling across cores. DuckDB reads fixed-width or
  dictionary Parquet pages; tickdb walks varints and decompresses all five
  columns of a block, because in version 1 they share one zstd frame.
- Before the performance work (single thread, same machine) tickdb took 98
  ms for OHLCV, 59 ms for VWAP and 77 ms for Top-N, and DuckDB was faster
  on all three.
- Not verified, with either version: larger-than-memory data, the as-of join against DuckDB, and concurrent queries.

An earlier version of this summary said tickdb was ~3x faster on OHLCV;
that result could not be reproduced and was retracted in
`docs/BENCHMARKS.md`. The July 2026 numbers, which had DuckDB winning every
query by 1.5-22x, are kept there as earlier results (machine not recorded,
old method). A later draft figure of 2.6x on OHLCV was also corrected to
about 1.8x (before the later speed-ups) when the harness was found to be
timing DuckDB's Python-object conversion (`docs/PERF_LOG.md`, entry 4b).
