/// Storage engine — the public face of the storage crate.
///
/// # Write path
///
/// ```text
/// ingest(trades) ──► WAL::append (crc-framed, optionally fsynced)
///               └──► Memtable::insert
///
/// if memtable.byte_size() ≥ FLUSH_THRESHOLD or wal too large:
///     flush() → sort + dedup per symbol → SegmentWriter → temp file
///                → fsync → atomic rename → Manifest::add_segment
///                → empty the memtable → WAL::truncate
/// ```
///
/// # Read path
///
/// Reads merge live segments (mmap'd) ∪ memtable (sorted on the fly).
///
/// The same trade can be in two of those places. Raft applies its whole log
/// again after a restart, and WAL recovery replays writes that had already
/// reached a segment if the process died between registering the segment and
/// truncating the WAL. Late trades can also land in a newer segment than
/// trades that came after them. `scan_units` hides both: it returns the data
/// in time order with every trade once, and all queries go through it.
///
/// # Thread safety
///
/// `Engine` is currently single-threaded — the caller is responsible for
/// serialising concurrent access.  The Raft integration layer in `crates/server`
/// will hold a `Mutex<Engine>`.
///
/// A query may still read blocks on several threads: `scan_units` hands out
/// only shared references to the segment readers and their block indexes,
/// which nothing changes while the caller holds `&Engine`.
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use format::compress::COMPRESS_ZSTD3;
use format::segment::{BlockMeta, ColumnBatch, SegmentReader, SegmentWriter, MAX_SYMBOL_NAME_LEN};
use format::types::{SymbolId, Trade};

use crate::error::Error;
use crate::files::{crash_point, sync_dir, write_atomic};
use crate::manifest::{Manifest, SegmentMeta};
use crate::memtable::Memtable;
use crate::mmap::MmapSegment;
use crate::wal::{FsyncPolicy, Wal};

/// Flush the memtable when it exceeds 256 MiB (§2.3).
const FLUSH_THRESHOLD_BYTES: usize = 256 * 1024 * 1024;

/// Subdirectory within data_dir that holds segment files.
const SEGMENTS_SUBDIR: &str = "segments";

/// WAL filename within data_dir.
const WAL_FILENAME: &str = "WAL";

/// One independent piece of a scan, not read yet (see `Engine::scan_units`).
///
/// Only read-only things are inside: a shared reference to a segment's
/// reader and to one entry of its block index, or memtable rows copied out.
/// So a list of units can be handed to several threads at once, each reading
/// different blocks, without sharing the `Engine` itself.
pub enum ScanUnit<'e> {
    /// A segment block: `reader.read_block(meta)` checks and decompresses it.
    Block {
        reader: &'e SegmentReader,
        meta: &'e BlockMeta,
    },
    /// Memtable rows, already in column form.
    Batch(ColumnBatch),
    /// Blocks and batches from different places (two segments, or a segment
    /// and the memtable) whose time ranges touch. They may interleave or
    /// hold the same trades, so they have to be merged: `batches` does that.
    /// Never holds another `Overlap`.
    Overlap(Vec<ScanUnit<'e>>),
}

impl<'e> ScanUnit<'e> {
    pub fn symbol_id(&self) -> SymbolId {
        match self {
            ScanUnit::Block { meta, .. } => meta.symbol_id,
            ScanUnit::Batch(batch) => batch.symbol_id,
            ScanUnit::Overlap(units) => units[0].symbol_id(),
        }
    }

    /// The unit's rows, decoded, sorted by `(ts, trade_id)` and with every
    /// trade once. A block is read whole, so rows outside the scan's range
    /// can be among them. More than one batch comes back only when an
    /// overlap mixes prices with different exponents.
    pub fn batches(&self) -> Result<Vec<ColumnBatch>, Error> {
        match self {
            ScanUnit::Block { reader, meta } => Ok(vec![reader.read_block(meta)?.decode_all()?]),
            ScanUnit::Batch(batch) => Ok(vec![batch.clone()]),
            ScanUnit::Overlap(units) => {
                let mut parts = Vec::with_capacity(units.len());
                for unit in units {
                    parts.extend(unit.batches()?);
                }
                Ok(merge_batches(&parts))
            }
        }
    }

    /// Smallest and largest ts of any row, without reading a block.
    fn ts_span(&self) -> (i64, i64) {
        match self {
            ScanUnit::Block { meta, .. } => (meta.min_ts, meta.max_ts),
            // Memtable batches are never empty and are sorted by ts.
            ScanUnit::Batch(batch) => (batch.ts[0], batch.ts[batch.ts.len() - 1]),
            ScanUnit::Overlap(units) => units.iter().fold((i64::MAX, i64::MIN), |span, unit| {
                let (lo, hi) = unit.ts_span();
                (span.0.min(lo), span.1.max(hi))
            }),
        }
    }

    /// Which segment the unit is from; `None` for the memtable. Units from
    /// one source are sorted and share no trade with each other.
    fn source(&self) -> Option<*const SegmentReader> {
        match self {
            ScanUnit::Block { reader, .. } => Some(*reader as *const SegmentReader),
            ScanUnit::Batch(_) | ScanUnit::Overlap(_) => None,
        }
    }
}

/// Puts `units` in time order and groups the ones that have to be merged
/// into `ScanUnit::Overlap`s. Afterwards no trade is in two units, and every
/// row of a unit comes before every row of the next one (rows at the very
/// same ts may be split over two units of one source).
///
/// Data that arrived in order needs no merging: segments cover separate
/// times, so each block stays a unit of its own and nothing is read here.
/// Only the zone maps are looked at, so this costs a sort of the unit list.
fn group_overlaps(mut units: Vec<ScanUnit<'_>>) -> Vec<ScanUnit<'_>> {
    units.sort_by_key(|unit| unit.ts_span());

    // The list can be cut before units[i] if no unit from i on touches a
    // unit before i that came from another source. Only the largest max_ts
    // so far matters, and the largest one from any other source than that.
    let mut cuts = vec![false; units.len()];
    let mut top: Option<(i64, Option<*const SegmentReader>)> = None;
    let mut second: Option<i64> = None;

    // next_other[i]: min_ts of the first unit after i from another source than
    // units[i], or None. Later units start no earlier than that one.
    let mut next_other: Vec<Option<i64>> = vec![None; units.len()];
    for i in (0..units.len().saturating_sub(1)).rev() {
        next_other[i] = if units[i + 1].source() != units[i].source() {
            Some(units[i + 1].ts_span().0)
        } else {
            next_other[i + 1]
        };
    }

    for (i, unit) in units.iter().enumerate() {
        let (min_ts, max_ts) = unit.ts_span();
        let source = unit.source();
        cuts[i] = match top {
            None => true,
            Some((top_max, top_source)) if top_source == source => {
                second.is_none_or(|max| min_ts > max)
                    && next_other[i].is_none_or(|next_min| next_min > top_max)
            }
            Some((top_max, _)) => min_ts > top_max,
        };

        match top {
            Some((top_max, top_source)) if top_source == source => {
                top = Some((top_max.max(max_ts), source));
            }
            Some((top_max, _)) if max_ts > top_max => {
                second = Some(top_max);
                top = Some((max_ts, source));
            }
            Some(_) => second = Some(second.map_or(max_ts, |max| max.max(max_ts))),
            None => top = Some((max_ts, source)),
        }
    }

    let mut groups: Vec<Vec<ScanUnit<'_>>> = Vec::new();
    for (unit, cut) in units.into_iter().zip(cuts) {
        match groups.last_mut() {
            Some(group) if !cut => group.push(unit),
            _ => groups.push(vec![unit]),
        }
    }
    groups
        .into_iter()
        .flat_map(|group| {
            if group.iter().all(|unit| unit.source() == group[0].source()) {
                group
            } else {
                vec![ScanUnit::Overlap(group)]
            }
        })
        .collect()
}

/// Merges batches of one symbol into rows sorted by `(ts, trade_id)`, each
/// trade once (the copy from the earliest batch). The result is cut into a
/// new batch wherever the price exponent changes.
fn merge_batches(parts: &[ColumnBatch]) -> Vec<ColumnBatch> {
    // (ts, trade_id, part, row): the last two make the order of copies fixed.
    let mut rows: Vec<(i64, u64, usize, usize)> = Vec::new();
    for (p, part) in parts.iter().enumerate() {
        rows.extend((0..part.ts.len()).map(|r| (part.ts[r], part.trade_id[r], p, r)));
    }
    rows.sort_unstable();
    rows.dedup_by_key(|&mut (ts, trade_id, _, _)| (ts, trade_id));

    rows.chunk_by(|a, b| parts[a.2].exponent == parts[b.2].exponent)
        .map(|run| ColumnBatch {
            symbol_id: parts[run[0].2].symbol_id,
            ts: run.iter().map(|row| row.0).collect(),
            price_mantissa: run
                .iter()
                .map(|row| parts[row.2].price_mantissa[row.3])
                .collect(),
            exponent: parts[run[0].2].exponent,
            size: run.iter().map(|row| parts[row.2].size[row.3]).collect(),
            side: run.iter().map(|row| parts[row.2].side[row.3]).collect(),
            trade_id: run.iter().map(|row| row.1).collect(),
        })
        .collect()
}

/// Drops the rows outside `[ts_start, ts_end]` from a batch sorted by ts.
/// `None` if nothing is left.
fn trim(mut batch: ColumnBatch, ts_start: i64, ts_end: i64) -> Option<ColumnBatch> {
    let lo = batch.ts.partition_point(|&ts| ts < ts_start);
    let hi = batch.ts.partition_point(|&ts| ts <= ts_end);
    if lo >= hi {
        return None;
    }
    if (lo, hi) != (0, batch.ts.len()) {
        fn cut<T>(column: &mut Vec<T>, lo: usize, hi: usize) {
            column.truncate(hi);
            column.drain(..lo);
        }
        cut(&mut batch.ts, lo, hi);
        cut(&mut batch.price_mantissa, lo, hi);
        cut(&mut batch.size, lo, hi);
        cut(&mut batch.side, lo, hi);
        cut(&mut batch.trade_id, lo, hi);
    }
    Some(batch)
}

pub struct Engine {
    data_dir: PathBuf,
    wal: Wal,
    memtable: Memtable,
    manifest: Manifest,
    /// Memory-mapped open segment files.
    /// Wrapped in Arc so scan iterators can hold a reference without borrowing
    /// the engine (enabling concurrent reads during a flush in future).
    open_segments: Vec<Arc<MmapSegment>>,
    /// Symbol name → id table (node-global).
    symbol_table: BTreeMap<String, SymbolId>,
    /// Inverse: id → name (for segment footer population).
    symbol_names: BTreeMap<SymbolId, String>,
    /// Next free symbol id.
    next_symbol_id: u32,
    /// Stored for future EveryNMs background-flush timer (not yet implemented).
    #[allow(dead_code)]
    fsync_policy: FsyncPolicy,
}

impl Engine {
    /// Opens an existing engine at `data_dir`, or creates a new one.
    ///
    /// # Recovery sequence
    ///   1. Load MANIFEST → open all listed segment files.
    ///   2. Replay WAL → insert all batches into memtable.
    ///   3. Load symbol table from symbols.json.
    pub fn open(data_dir: impl AsRef<Path>, fsync_policy: FsyncPolicy) -> Result<Self, Error> {
        let data_dir = data_dir.as_ref().to_path_buf();
        fs::create_dir_all(&data_dir)?;
        fs::create_dir_all(data_dir.join(SEGMENTS_SUBDIR))?;

        let manifest = Manifest::load(&data_dir)?;
        let symbol_table = Manifest::load_symbol_table(&data_dir)?;

        // Build the inverse map and find the next free id.
        let mut symbol_names: BTreeMap<SymbolId, String> = BTreeMap::new();
        let mut max_id: u32 = 0;
        for (name, &id) in &symbol_table {
            symbol_names.insert(id, name.clone());
            if id >= max_id {
                max_id = id + 1;
            }
        }
        let next_symbol_id = max_id;

        // Open all segments listed in the manifest via mmap.
        let mut open_segments = Vec::new();
        for seg_meta in &manifest.segments {
            let seg_path = data_dir.join(&seg_meta.path);
            let seg = MmapSegment::open(&seg_path)?;
            open_segments.push(Arc::new(seg));
        }

        // Replay WAL into fresh memtable.
        let (wal, wal_batches) = Wal::open(data_dir.join(WAL_FILENAME), fsync_policy)?;
        sync_dir(&data_dir)?; // in case the WAL is new
        let mut memtable = Memtable::new();
        for batch in wal_batches {
            memtable.insert(&batch);
        }

        tracing::info!(
            data_dir = %data_dir.display(),
            segments = open_segments.len(),
            memtable_bytes = memtable.byte_size(),
            "engine opened"
        );

        Ok(Engine {
            data_dir,
            wal,
            memtable,
            manifest,
            open_segments,
            symbol_table,
            symbol_names,
            next_symbol_id,
            fsync_policy,
        })
    }

    /// Resolves a symbol name to its id, creating a new entry if unknown.
    pub fn intern_symbol(&mut self, name: &str) -> Result<SymbolId, Error> {
        if let Some(&id) = self.symbol_table.get(name) {
            return Ok(id);
        }
        if name.len() > MAX_SYMBOL_NAME_LEN {
            return Err(Error::SymbolNameTooLong { len: name.len() });
        }
        let id = self.next_symbol_id;
        self.symbol_table.insert(name.to_owned(), id);
        // The id must not be used before it is saved. Otherwise the next
        // symbol after a restart could get the same one.
        if let Err(e) = Manifest::save_symbol_table(&self.data_dir, &self.symbol_table) {
            self.symbol_table.remove(name);
            return Err(e);
        }
        self.next_symbol_id += 1;
        self.symbol_names.insert(id, name.to_owned());
        Ok(id)
    }

    /// Looks up a symbol id by name without creating a new entry.
    ///
    /// Returns `None` if the symbol is not in the table — unlike `intern_symbol`
    /// this never modifies state, making it safe to call on a read-only engine
    /// handle (e.g., after recovery in tests).
    pub fn intern_symbol_ro(&self, name: &str) -> Option<SymbolId> {
        self.symbol_table.get(name).copied()
    }

    /// Provides read access to the data directory root (for snapshot
    /// bundling, milestone 9: the raft layer needs to locate the manifest
    /// and segment files on disk to package a leader-installed snapshot).
    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }

    /// Provides read access to the manifest (for stats / admin commands).
    pub fn manifest(&self) -> &crate::manifest::Manifest {
        &self.manifest
    }

    /// Returns the name for a symbol id, if known.
    pub fn symbol_name(&self, id: SymbolId) -> Option<&str> {
        self.symbol_names.get(&id).map(|s| s.as_str())
    }

    /// Ingests a batch of trades.
    ///
    /// 1. Appends to WAL (with configured fsync policy).
    /// 2. Inserts into memtable.
    /// 3. If memtable exceeds the flush threshold, flushes synchronously.
    ///
    /// Under `FsyncPolicy::EveryWrite`, the function does not return until the
    /// WAL record is on stable storage.
    pub fn ingest(&mut self, trades: &[Trade]) -> Result<(), Error> {
        self.wal.append(trades)?;
        self.memtable.insert(trades);

        if self.memtable.byte_size() >= FLUSH_THRESHOLD_BYTES || self.wal.needs_flush() {
            self.flush()?;
        }

        Ok(())
    }

    /// Explicitly flushes the memtable to a segment file, even if below threshold.
    ///
    /// Flush procedure:
    ///   1. Sort the memtable and write its rows to a segment: temp file,
    ///      fsync, atomic rename into place.
    ///   2. Open the segment.
    ///   3. Register it in the manifest (another atomic rename).
    ///   4. Empty the memtable and the WAL.
    ///
    /// If anything before step 4 fails, the memtable and the WAL still have
    /// all the rows, and the next flush writes them.
    pub fn flush(&mut self) -> Result<(), Error> {
        if self.memtable.is_empty() {
            return Ok(());
        }

        // Determine the date partition from the minimum ts in the memtable.
        // We use UTC date of the earliest trade in this flush batch.
        let date = self.memtable_date();

        self.memtable.sort();
        let total_rows: u64 = self.memtable.iter().map(|(_, t)| t.len() as u64).sum();

        // Compute overall min/max ts across all symbols for the manifest entry.
        let ts = |t: Option<&Trade>| t.map(|t| t.ts);
        let first = self.memtable.iter().filter_map(|(_, t)| ts(t.first()));
        let last = self.memtable.iter().filter_map(|(_, t)| ts(t.last()));
        let (min_ts, max_ts) = (first.min().unwrap_or(0), last.max().unwrap_or(0));

        let generation = self.manifest.next_generation(&date);

        // ── Build segment file in memory ─────────────────────────────────────
        let created_unix_s = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        let mut writer = SegmentWriter::new(created_unix_s, COMPRESS_ZSTD3);

        for (symbol_id, trades) in self.memtable.iter() {
            writer.add_trades(symbol_id, trades)?;
        }

        // Build symbol dict for segment footer (only symbols present in this flush).
        let symbol_dict: BTreeMap<SymbolId, String> = self
            .memtable
            .symbol_ids()
            .filter_map(|id| self.symbol_names.get(&id).map(|name| (id, name.clone())))
            .collect();

        let segment_bytes = writer.finish(&symbol_dict)?;

        // ── Write the file and open it for reads (via mmap) ──────────────────
        let date_dir = self.data_dir.join(SEGMENTS_SUBDIR).join(&date);
        if !date_dir.exists() {
            fs::create_dir_all(&date_dir)?;
            sync_dir(&self.data_dir.join(SEGMENTS_SUBDIR))?;
        }
        let seg_rel_path = format!("{SEGMENTS_SUBDIR}/{date}/{generation}.tkdb");
        let seg_abs_path = self.data_dir.join(&seg_rel_path);
        write_atomic(&seg_abs_path, &segment_bytes)?;
        let new_seg = MmapSegment::open(&seg_abs_path)?;

        // ── Register in manifest (atomic) ────────────────────────────────────
        let meta = SegmentMeta {
            path: seg_rel_path.clone(),
            date: date.clone(),
            min_ts,
            max_ts,
            row_count: total_rows,
            generation,
        };
        self.manifest.add_segment(meta)?;

        // ── The segment has the rows now ─────────────────────────────────────
        self.open_segments.push(Arc::new(new_seg));
        self.memtable.clear();
        crash_point()?;
        self.wal.truncate()?;

        tracing::info!(
            date,
            generation,
            rows = total_rows,
            path = seg_rel_path,
            "flushed segment"
        );

        Ok(())
    }

    /// The trades of `symbol_id` with `ts_start <= ts <= ts_end`, in batches,
    /// sorted by ts and with every trade once. A block is read only when the
    /// caller asks for its batch.
    pub fn scan(
        &self,
        symbol_id: SymbolId,
        ts_start: i64,
        ts_end: i64,
    ) -> impl Iterator<Item = Result<ColumnBatch, Error>> + '_ {
        self.scan_units(symbol_id, ts_start, ts_end)
            .into_iter()
            .flat_map(move |unit| {
                let batches = match unit.batches() {
                    Ok(batches) => batches,
                    Err(e) => return vec![Err(e)],
                };
                batches
                    .into_iter()
                    .filter_map(|batch| trim(batch, ts_start, ts_end))
                    .map(Ok)
                    .collect()
            })
    }

    /// The work list of a scan, without reading any block: every block that
    /// can hold a row in range (by its zone map) and the memtable's rows in
    /// range (copied out here, on the calling thread).
    ///
    /// The units are in time order and no trade is in two of them, so a query
    /// can read and aggregate each one on its own, on any thread, and combine
    /// the results in this order. Units that would break that promise, because
    /// two segments or a segment and the memtable cover the same time, come
    /// grouped as one `ScanUnit::Overlap`.
    pub fn scan_units(&self, symbol_id: SymbolId, ts_start: i64, ts_end: i64) -> Vec<ScanUnit<'_>> {
        let mut units: Vec<ScanUnit<'_>> = Vec::new();
        for seg in &self.open_segments {
            let reader = &seg.reader;
            for meta in reader.blocks_for(symbol_id, ts_start, ts_end) {
                units.push(ScanUnit::Block { reader, meta });
            }
        }
        let batches = self.memtable_scan(symbol_id, ts_start, ts_end);
        units.extend(batches.into_iter().map(ScanUnit::Batch));
        group_overlaps(units)
    }

    /// Scans all trades for a symbol from the memtable (snapshot — reads current state).
    fn memtable_scan(&self, symbol_id: SymbolId, ts_start: i64, ts_end: i64) -> Vec<ColumnBatch> {
        // The memtable is unsorted in-memory; we need a sorted view.
        // Clone and sort the trades for the symbol — this is the read path cost
        // accepted in §2.4: "memtable scanned last, sorted on the fly".
        // Use the public accessor for read-only access to the memtable bucket.
        let mut trades: Vec<&Trade> = self
            .memtable
            .iter_symbol(symbol_id)
            .filter(|t| t.ts >= ts_start && t.ts <= ts_end)
            .collect();

        if trades.is_empty() {
            return Vec::new();
        }

        trades.sort_unstable_by_key(|t| (t.ts, t.trade_id));
        // The same trade can be here twice, e.g. after Raft re-applied its log.
        trades.dedup_by_key(|t| (t.ts, t.trade_id));

        // Convert to ColumnBatch chunks of ≤ 4096 rows (the query layer batch
        // size). A batch has one price exponent, so "100.5" and "100.25"
        // cannot share one as they are.
        const BATCH_SIZE: usize = 4096;
        trades
            .chunk_by(|a, b| a.price.exponent == b.price.exponent)
            .flat_map(|run| run.chunks(BATCH_SIZE))
            .map(|chunk| ColumnBatch {
                symbol_id,
                ts: chunk.iter().map(|t| t.ts).collect(),
                price_mantissa: chunk.iter().map(|t| t.price.mantissa).collect(),
                exponent: chunk[0].price.exponent,
                size: chunk.iter().map(|t| t.size).collect(),
                side: chunk.iter().map(|t| t.side.as_u8()).collect(),
                trade_id: chunk.iter().map(|t| t.trade_id).collect(),
            })
            .collect()
    }

    /// Returns UTC date string "YYYY-MM-DD" derived from the earliest ts in the memtable.
    fn memtable_date(&self) -> String {
        // Find the min ts across all buffered symbols.
        let min_ts = self
            .memtable
            .symbol_ids()
            .flat_map(|sid| {
                // Iterate in insert order — we only need a min, not sort.
                self.memtable.iter_symbol(sid).map(|t| t.ts)
            })
            .min()
            .unwrap_or(0);

        ts_ns_to_date(min_ts)
    }

    /// Triggers compaction for `date` if the segment count exceeds the threshold.
    ///
    /// Not called by `flush`: compaction runs only when asked for, through the
    /// CLI's compact command or `POST /admin/compact`.
    pub fn maybe_compact(&mut self, date: &str) -> Result<bool, Error> {
        let ran = crate::compaction::maybe_compact(&self.data_dir, date, &mut self.manifest)?;

        if ran {
            // Open the segments that are in the manifest now.
            // Any readers that held Arc<MmapSegment> before this call continue
            // reading safely via their existing Arc references.
            self.reload_open_segments()?;
        }

        Ok(ran)
    }

    /// Reloads `open_segments` from the current manifest state.
    ///
    /// Called after compaction to ensure the engine's in-memory segment list
    /// reflects the on-disk manifest.
    fn reload_open_segments(&mut self) -> Result<(), Error> {
        let mut segments = Vec::new();
        for meta in &self.manifest.segments {
            let segment = MmapSegment::open(self.data_dir.join(&meta.path))?;
            segments.push(Arc::new(segment));
        }
        // If one can't be opened, the old ones stay: they have the same rows.
        self.open_segments = segments;
        Ok(())
    }
}

/// Converts a nanosecond Unix timestamp to a UTC date string "YYYY-MM-DD".
///
/// Uses integer arithmetic to avoid a chrono/time dependency — the spec's
/// allowed deps list does not include those crates.
fn ts_ns_to_date(ts_ns: i64) -> String {
    let ts_s = (ts_ns / 1_000_000_000).max(0) as u64;
    let days_since_epoch = ts_s / 86400;

    // Gregorian calendar computation (Fliegel-Van Flandern algorithm).
    let jd = days_since_epoch as i64 + 2440588; // Unix epoch = JD 2440588
    let l = jd + 68569;
    let n = (4 * l) / 146097;
    let l = l - (146097 * n + 3) / 4;
    let i = (4000 * (l + 1)) / 1461001;
    let l = l - (1461 * i) / 4 + 31;
    let j = (80 * l) / 2447;
    let day = l - (2447 * j) / 80;
    let l = j / 11;
    let month = j + 2 - 12 * l;
    let year = 100 * (n - 49) + i + l;

    format!("{year:04}-{month:02}-{day:02}")
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::CRASH_AT;
    use format::dz::Decimal64;
    use format::types::Side;

    struct TempDir(std::path::PathBuf);
    impl TempDir {
        fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static CTR: AtomicU64 = AtomicU64::new(0);
            let n = CTR.fetch_add(1, Ordering::Relaxed);
            let p = std::env::temp_dir().join(format!("tickdb_eng_{n}"));
            std::fs::create_dir_all(&p).unwrap();
            TempDir(p)
        }
        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn make_trade(symbol: SymbolId, ts: i64, trade_id: u64) -> Trade {
        Trade {
            symbol,
            ts,
            price: Decimal64 {
                mantissa: 5_000_000 + trade_id as i64 % 100,
                exponent: -2,
            },
            size: trade_id % 500 + 1,
            side: Side::Buy,
            trade_id,
        }
    }

    fn open_engine(dir: &TempDir) -> Engine {
        Engine::open(dir.path(), FsyncPolicy::Never).unwrap()
    }

    #[test]
    fn ts_ns_to_date_epoch() {
        assert_eq!(ts_ns_to_date(0), "1970-01-01");
    }

    #[test]
    fn ts_ns_to_date_known() {
        // 2024-01-15 00:00:00 UTC = 1705276800 seconds = 1705276800_000_000_000 ns
        let ts = 1_705_276_800_000_000_000i64;
        assert_eq!(ts_ns_to_date(ts), "2024-01-15");
    }

    #[test]
    fn ingest_and_scan_memtable_only() {
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let sym = e.intern_symbol("BTCUSDT").unwrap();

        let trades: Vec<Trade> = (0..100)
            .map(|i| make_trade(sym, i * 1_000_000, i as u64))
            .collect();
        e.ingest(&trades).unwrap();

        let batches: Vec<ColumnBatch> = e
            .scan(sym, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        let total: usize = batches.iter().map(|b| b.ts.len()).sum();
        assert_eq!(total, 100);
    }

    #[test]
    fn flush_and_rescan() {
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let sym = e.intern_symbol("ETHUSDT").unwrap();

        let trades: Vec<Trade> = (0..500)
            .map(|i| make_trade(sym, 1_700_000_000_000_000_000 + i * 100_000, i as u64))
            .collect();
        e.ingest(&trades).unwrap();
        e.flush().unwrap();

        // After flush, memtable is empty; scan reads from the segment.
        let batches: Vec<ColumnBatch> = e
            .scan(sym, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        let total: usize = batches.iter().map(|b| b.ts.len()).sum();
        assert_eq!(total, 500);
    }

    #[test]
    fn recovery_after_flush() {
        let dir = TempDir::new();
        let sym_id;

        {
            let mut e = open_engine(&dir);
            sym_id = e.intern_symbol("XYZUSDT").unwrap();
            let trades: Vec<Trade> = (0..200)
                .map(|i| make_trade(sym_id, 1_700_000_000_000_000_000 + i * 100_000, i as u64))
                .collect();
            e.ingest(&trades).unwrap();
            e.flush().unwrap();
            // Engine drops here — simulates restart.
        }

        // Reopen from disk.
        let e2 = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
        let batches: Vec<ColumnBatch> = e2
            .scan(sym_id, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        let total: usize = batches.iter().map(|b| b.ts.len()).sum();
        assert_eq!(total, 200);
    }

    #[test]
    fn recovery_replays_wal() {
        // Ingest but do NOT flush; reopen and verify WAL replay.
        let dir = TempDir::new();
        let sym_id;

        {
            let mut e = open_engine(&dir);
            sym_id = e.intern_symbol("SOLANA").unwrap();
            let trades: Vec<Trade> = (0..50)
                .map(|i| make_trade(sym_id, 1_700_000_000_000_000_000 + i * 100_000, i as u64))
                .collect();
            e.ingest(&trades).unwrap();
            // Drop without flush — WAL remains.
        }

        let e2 = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
        let batches: Vec<ColumnBatch> = e2
            .scan(sym_id, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        let total: usize = batches.iter().map(|b| b.ts.len()).sum();
        assert_eq!(total, 50);
    }

    #[test]
    fn dedup_across_reingest() {
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let sym = e.intern_symbol("BNBUSDT").unwrap();

        let trades: Vec<Trade> = (0..10)
            .map(|i| make_trade(sym, i * 1000, i as u64))
            .collect();
        // Ingest twice (simulates re-ingest after a reconnect).
        e.ingest(&trades).unwrap();
        e.ingest(&trades).unwrap();
        e.flush().unwrap();

        let batches: Vec<ColumnBatch> = e
            .scan(sym, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        let total: usize = batches.iter().map(|b| b.ts.len()).sum();
        // Every trade is there once, not twice.
        assert_eq!(total, 10);
    }

    #[test]
    fn scan_matches_units_cut_to_the_range() {
        // Two segments plus memtable rows, in time order: no unit overlaps
        // another, and scan gives the units' rows that are in the range.
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let sym = e.intern_symbol("BLK").unwrap();
        let other = e.intern_symbol("OTHER").unwrap();
        let base = 1_700_000_000_000_000_000i64;
        let trades: Vec<Trade> = (0..700)
            .map(|i| make_trade(sym, base + i * 100_000, i as u64))
            .collect();
        let others: Vec<Trade> = (0..50)
            .map(|i| make_trade(other, base + i * 1_000_000, i as u64))
            .collect();
        e.ingest(&others).unwrap();
        e.ingest(&trades[..300]).unwrap();
        e.flush().unwrap();
        e.ingest(&trades[300..600]).unwrap();
        e.flush().unwrap();
        e.ingest(&trades[600..]).unwrap();

        let ranges = [
            (i64::MIN, i64::MAX),
            (trades[150].ts, trades[450].ts),
            (trades[650].ts, i64::MAX),
            (0, 1),
        ];
        for (start, end) in ranges {
            let units = e.scan_units(sym, start, end);
            assert!(!units.iter().any(|u| matches!(u, ScanUnit::Overlap(_))));
            let want: Vec<ColumnBatch> = units
                .iter()
                .flat_map(|unit| unit.batches().unwrap())
                .filter_map(|batch| trim(batch, start, end))
                .collect();
            let got: Vec<ColumnBatch> = e.scan(sym, start, end).collect::<Result<_, _>>().unwrap();
            assert_eq!(format!("{got:?}"), format!("{want:?}"));

            let ids: Vec<u64> = got.iter().flat_map(|b| b.trade_id.clone()).collect();
            let in_range = trades.iter().filter(|t| t.ts >= start && t.ts <= end);
            assert_eq!(ids, in_range.map(|t| t.trade_id).collect::<Vec<_>>());
        }
    }

    #[test]
    fn conservation_invariant() {
        // Property: ingest(random trades) → flush → scan returns exactly the
        // sorted, deduplicated input.  This is the Phase 1 correctness story.
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let sym = e.intern_symbol("PROP").unwrap();

        let mut trades: Vec<Trade> = (0..300)
            .map(|i| {
                make_trade(
                    sym,
                    1_700_000_000_000_000_000 + (i * 17 % 300) * 100_000,
                    (i % 150) as u64,
                )
            })
            .collect();

        e.ingest(&trades).unwrap();
        e.flush().unwrap();

        trades.sort_unstable_by_key(|t| (t.ts, t.trade_id));
        trades.dedup_by_key(|t| (t.ts, t.trade_id));

        let scanned: Vec<i64> = e
            .scan(sym, i64::MIN, i64::MAX)
            .flat_map(|r| r.unwrap().ts)
            .collect();

        let expected: Vec<i64> = trades.iter().map(|t| t.ts).collect();
        assert_eq!(scanned, expected);
    }

    fn ids(e: &Engine, sym: SymbolId) -> Vec<u64> {
        e.scan(sym, i64::MIN, i64::MAX)
            .flat_map(|batch| batch.unwrap().trade_id)
            .collect()
    }

    /// Stops a flush and the compaction after it at every step that touches
    /// the disk, one after the other, and checks that all trades are there:
    /// in the engine that got the error, and in one opened after a crash.
    #[test]
    fn a_flush_or_compaction_that_stops_anywhere_loses_nothing() {
        let mut stops = 0;
        for crash in [true, false] {
            for step in 0.. {
                let dir = TempDir::new();
                let mut e = open_engine(&dir);
                let sym = e.intern_symbol("S").unwrap();
                let rows = 10 * (crate::COMPACTION_TRIGGER as u64 + 1);
                let trades: Vec<Trade> = (0..rows + 10)
                    .map(|i| make_trade(sym, i as i64, i))
                    .collect();
                let (now, later) = trades.split_at(rows as usize);
                for (i, chunk) in now.chunks(10).enumerate() {
                    e.ingest(chunk).unwrap();
                    if i < crate::COMPACTION_TRIGGER {
                        e.flush().unwrap();
                    }
                }

                CRASH_AT.set(Some(step));
                let result = e.flush().and_then(|()| e.maybe_compact("1970-01-01"));
                let finished = CRASH_AT.take() != Some(0);
                if finished {
                    assert!(result.unwrap(), "compaction did not run");
                } else {
                    stops += 1;
                }

                let want: Vec<u64> = (0..rows + 10).collect();
                if crash {
                    e = open_engine(&dir);
                }
                assert_eq!(ids(&e, sym), want[..rows as usize], "step {step}");
                e.ingest(later).unwrap();
                e.flush().unwrap();
                e.maybe_compact("1970-01-01").unwrap();
                assert_eq!(ids(&e, sym), want, "step {step}, later");
                assert_eq!(ids(&open_engine(&dir), sym), want, "step {step}, reopened");
                if finished {
                    break;
                }
            }
        }
        assert!(stops > 20, "only {stops} steps");
    }

    #[test]
    fn a_symbol_that_could_not_be_saved_has_no_id() {
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        CRASH_AT.set(Some(0));
        assert!(e.intern_symbol("A").is_err());
        CRASH_AT.set(None);
        assert_eq!(e.intern_symbol_ro("A"), None);
        let b = e.intern_symbol("B").unwrap();
        let a = e.intern_symbol("A").unwrap();
        assert_ne!(a, b);
        assert_eq!(open_engine(&dir).intern_symbol_ro("A"), Some(a));
    }

    #[test]
    fn a_symbol_name_that_does_not_fit_a_segment_is_refused() {
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let longest = "A".repeat(65_535);
        let sym = e.intern_symbol(&longest).unwrap();
        assert!(matches!(
            e.intern_symbol(&"A".repeat(65_536)),
            Err(Error::SymbolNameTooLong { len: 65_536 })
        ));
        e.ingest(&[make_trade(sym, 1, 1)]).unwrap();
        e.flush().unwrap();
        assert_eq!(ids(&open_engine(&dir), sym), [1]);
    }

    /// Binance numbers trades per symbol, but other sources start again every
    /// day. The same id at another time is another trade.
    #[test]
    fn a_reused_trade_id_is_kept_through_flush_and_compaction() {
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let sym = e.intern_symbol("S").unwrap();
        let n = crate::COMPACTION_TRIGGER as i64 + 1;
        for i in 0..n {
            e.ingest(&[make_trade(sym, 2 * i, 7), make_trade(sym, 2 * i + 1, 7)])
                .unwrap();
            assert_eq!(ids(&e, sym).len() as i64, 2 * (i + 1));
            e.flush().unwrap();
            assert_eq!(ids(&e, sym).len() as i64, 2 * (i + 1));
        }
        assert!(e.maybe_compact("1970-01-01").unwrap());
        assert_eq!(ids(&e, sym), vec![7; 2 * n as usize]);
    }

    /// Which rows end up merged. Letters are segments, `m` is the memtable.
    #[test]
    fn only_units_that_touch_another_source_are_grouped() {
        let dir = TempDir::new();
        let mut e = open_engine(&dir);
        let sym = e.intern_symbol("G").unwrap();
        let mut segment = |ids: &[i64], flush: bool| {
            let trades: Vec<Trade> = ids.iter().map(|&i| make_trade(sym, i, i as u64)).collect();
            e.ingest(&trades).unwrap();
            if flush {
                e.flush().unwrap();
            }
        };
        segment(&[10, 20], true); // a
        segment(&[0, 5], true); // b, before a
        segment(&[20, 30], true); // c, shares an instant (and a trade) with a
        segment(&[40, 50], true); // d
        segment(&[60, 61], false); // m

        let units = e.scan_units(sym, i64::MIN, i64::MAX);
        let spans: Vec<(i64, i64)> = units.iter().map(|u| u.ts_span()).collect();
        assert_eq!(spans, [(0, 5), (10, 30), (40, 50), (60, 61)]);
        let grouped: Vec<bool> = units
            .iter()
            .map(|u| matches!(u, ScanUnit::Overlap(_)))
            .collect();
        assert_eq!(grouped, [false, true, false, false]);

        let ts: Vec<i64> = e.scan(sym, 10, 30).flat_map(|b| b.unwrap().ts).collect();
        assert_eq!(ts, [10, 20, 30]);
    }
}
