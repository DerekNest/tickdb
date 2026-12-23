/// Write-ahead log (WAL).
///
/// # Record format (matches FORMAT.md §WAL)
///
/// ```text
/// [ len:     u32 LE ]   byte length of payload
/// [ crc32:   u32 LE ]   crc32 of payload only (not of len itself)
/// [ payload: bytes ]   hand-rolled serialization of Vec<Trade>
/// ```
///
/// Each Trade is serialized as fixed-width little-endian fields:
///   symbol   u32   4 bytes
///   ts       i64   8 bytes
///   mantissa i64   8 bytes
///   exponent i8    1 byte
///   size     u64   8 bytes
///   side     u8    1 byte
///   trade_id u64   8 bytes
///                 -------
///                 38 bytes per trade
///
/// # Recovery
///
/// A crash can only damage the end of the file, because every append starts
/// after the last good record. What it left there is cut off, so that the next
/// append follows a good record again. If there is a good record after a bad
/// one, something else happened to the file. Opening it is an error then,
/// because going on would throw away writes that were acknowledged.
///
/// (After a power failure this can also happen to a log written with a policy
/// other than `EveryWrite`: several records may not have reached the disk yet,
/// and the disk is free to write a later one first.)
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use format::types::{Decimal64, Side, Trade};

use crate::error::Error;

/// Bytes per serialized Trade (fixed-width, no padding).
pub const TRADE_WIRE_SIZE: usize = 4 + 8 + 8 + 1 + 8 + 1 + 8; // = 38

/// Bytes in front of a record's payload: its length and its checksum.
const HEADER_LEN: usize = 4 + 4;

/// Controls how often the WAL is fsynced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    /// fsync after every appended record.  Strongest durability; slowest.
    EveryWrite,
    /// fsync at most once every N milliseconds.  Batches durability cost.
    /// Default value from §2.3: 50 ms.
    EveryNMs(u64),
    /// Never fsync.  Fastest; data may be lost on OS crash.  Test use only.
    Never,
}

pub struct Wal {
    file: File,
    policy: FsyncPolicy,
    /// Total bytes written since last truncation — used for the 1 GiB flush trigger.
    bytes_written: u64,
    /// Wall-clock time of the last fsync (for EveryNMs).
    last_fsync: Instant,
    /// Set when an append failed. Part of its record may be in the file, and a
    /// record written after that could not be read back. So nothing more is
    /// written until the log is emptied or opened again.
    broken: bool,
}

impl Wal {
    /// Maximum WAL size before the engine triggers a flush (§2.3).
    pub const MAX_BYTES: u64 = 1024 * 1024 * 1024; // 1 GiB

    /// Opens the WAL file at `path`, or creates it. Returns the batches in it
    /// as well, and is ready to append after the last of them.
    pub fn open(
        path: impl AsRef<Path>,
        policy: FsyncPolicy,
    ) -> Result<(Self, Vec<Vec<Trade>>), Error> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.as_ref())?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;

        let (batches, good) = read_records(&bytes)?;
        if good < bytes.len() {
            tracing::warn!(
                offset = good,
                dropped_bytes = bytes.len() - good,
                "WAL: dropping the unfinished record at the end"
            );
            file.set_len(good as u64)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(good as u64))?;

        let wal = Wal {
            file,
            policy,
            bytes_written: good as u64,
            last_fsync: Instant::now(),
            broken: false,
        };
        Ok((wal, batches))
    }

    /// Total bytes written to this WAL since last truncation.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Returns true if the WAL has grown past the 1 GiB flush threshold.
    pub fn needs_flush(&self) -> bool {
        self.bytes_written >= Self::MAX_BYTES
    }

    /// Appends a batch of trades as a single WAL record.
    ///
    /// Under `FsyncPolicy::EveryWrite`, this call does not return until the
    /// data is on stable storage — the Raft persistence rule adapted to the
    /// single-node WAL: we must not ack the write before fsync.
    ///
    /// Under `FsyncPolicy::EveryNMs(n)`, an fsync is issued if at least `n`
    /// milliseconds have elapsed since the last one.
    pub fn append(&mut self, trades: &[Trade]) -> Result<(), Error> {
        if self.broken {
            return Err(Error::WalBroken);
        }
        let payload = serialize_trades(trades);
        let len = u32::try_from(payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL record over 4 GiB"))?;
        let mut record = Vec::with_capacity(HEADER_LEN + payload.len());
        record.extend_from_slice(&len.to_le_bytes());
        record.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        record.extend_from_slice(&payload);

        self.broken = true; // until all of it worked
        self.file.write_all(&record)?;
        let sync = match self.policy {
            FsyncPolicy::EveryWrite => true,
            FsyncPolicy::EveryNMs(ms) => self.last_fsync.elapsed() >= Duration::from_millis(ms),
            FsyncPolicy::Never => false,
        };
        if sync {
            self.file.sync_data()?;
            self.last_fsync = Instant::now();
        }
        self.broken = false;
        self.bytes_written += record.len() as u64;
        Ok(())
    }

    /// Truncates the WAL file to zero bytes and resets the cursor.
    ///
    /// Called after a successful segment flush.  The manifest is updated
    /// before this call; if we crash between manifest update and WAL
    /// truncation, recovery replays a WAL whose trades are already in the
    /// segment — the dedup-by-trade_id in the memtable handles the overlap.
    pub fn truncate(&mut self) -> Result<(), Error> {
        self.file.set_len(0)?;
        self.file.seek(SeekFrom::Start(0))?;
        self.bytes_written = 0;
        self.broken = false;
        Ok(())
    }
}

/// Returns the batches in `bytes` and how many bytes at the start are good
/// records. See the top of this file for what happens to the rest.
fn read_records(bytes: &[u8]) -> Result<(Vec<Vec<Trade>>, usize), Error> {
    let mut batches = Vec::new();
    let mut pos = 0;
    while let Some(payload) = record_payload(&bytes[pos..]) {
        batches.push(deserialize_trades(payload));
        pos += HEADER_LEN + payload.len();
    }
    // Eight zero bytes are a good record of no trades. That proves nothing.
    let is_record = |at| record_payload(&bytes[at..]).is_some_and(|p| !p.is_empty());
    if (pos + 1..bytes.len()).any(is_record) {
        return Err(Error::WalDamaged { offset: pos });
    }
    Ok((batches, pos))
}

/// The payload of the record that `bytes` starts with, if it is whole.
fn record_payload(bytes: &[u8]) -> Option<&[u8]> {
    let (header, rest) = bytes.split_at_checked(HEADER_LEN)?;
    let int = |at: usize| u32::from_le_bytes(std::array::from_fn(|i| header[at + i]));
    let len = int(0) as usize;
    let payload = rest.get(..len)?;
    (len.is_multiple_of(TRADE_WIRE_SIZE) && crc32fast::hash(payload) == int(4)).then_some(payload)
}

// ── Serialization ─────────────────────────────────────────────────────────────

/// Serializes a slice of trades into a compact fixed-width byte payload.
///
/// Using fixed-width fields (no varints) here because:
/// 1. WAL records are held in memory during recovery — size matters less than
///    throughput of the serialization path.
/// 2. Fixed-width makes the format self-describing and trivial to verify.
pub fn serialize_trades(trades: &[Trade]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(trades.len() * TRADE_WIRE_SIZE);
    for t in trades {
        buf.extend_from_slice(&t.symbol.to_le_bytes());
        buf.extend_from_slice(&t.ts.to_le_bytes());
        buf.extend_from_slice(&t.price.mantissa.to_le_bytes());
        buf.push(t.price.exponent as u8);
        buf.extend_from_slice(&t.size.to_le_bytes());
        buf.push(t.side.as_u8());
        buf.extend_from_slice(&t.trade_id.to_le_bytes());
    }
    buf
}

/// Reads back what `serialize_trades` wrote.
fn deserialize_trades(payload: &[u8]) -> Vec<Trade> {
    let (trades, _) = payload.as_chunks::<TRADE_WIRE_SIZE>();
    trades
        .iter()
        .map(|t| Trade {
            symbol: u32::from_le_bytes(bytes_at(t, 0)),
            ts: i64::from_le_bytes(bytes_at(t, 4)),
            price: Decimal64 {
                mantissa: i64::from_le_bytes(bytes_at(t, 12)),
                exponent: t[20] as i8,
            },
            size: u64::from_le_bytes(bytes_at(t, 21)),
            side: Side::from_u8(t[29]),
            trade_id: u64::from_le_bytes(bytes_at(t, 30)),
        })
        .collect()
}

fn bytes_at<const N: usize>(bytes: &[u8], at: usize) -> [u8; N] {
    std::array::from_fn(|i| bytes[at + i])
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use format::dz::Decimal64;
    use std::sync::atomic::{AtomicU64, Ordering};

    static CTR: AtomicU64 = AtomicU64::new(0);

    struct NamedTempFile(std::path::PathBuf);
    impl NamedTempFile {
        fn new() -> Self {
            let n = CTR.fetch_add(1, Ordering::Relaxed);
            NamedTempFile(std::env::temp_dir().join(format!("tickdb_wal_test_{n}.wal")))
        }
        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }
    impl Drop for NamedTempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn sample_trade(id: u64) -> Trade {
        Trade {
            symbol: 1,
            ts: 1_700_000_000_000_000_000 + id as i64 * 100_000,
            price: Decimal64 {
                mantissa: 5_000_000 + id as i64 % 10,
                exponent: -2,
            },
            size: id % 1000 + 1,
            side: Side::Buy,
            trade_id: id,
        }
    }

    #[test]
    fn serialize_deserialize_roundtrip() {
        let trades: Vec<Trade> = (0..100).map(sample_trade).collect();
        let payload = serialize_trades(&trades);
        assert_eq!(payload.len(), 100 * TRADE_WIRE_SIZE);
        let decoded = deserialize_trades(&payload);
        assert_eq!(decoded.len(), trades.len());
        for (a, b) in trades.iter().zip(decoded.iter()) {
            assert_eq!(a.symbol, b.symbol);
            assert_eq!(a.ts, b.ts);
            assert_eq!(a.price, b.price);
            assert_eq!(a.size, b.size);
            assert_eq!(a.trade_id, b.trade_id);
        }
    }

    /// Trade ids of each batch in the log.
    fn batches(f: &NamedTempFile) -> Vec<Vec<u64>> {
        let (_, batches) = Wal::open(f.path(), FsyncPolicy::Never).unwrap();
        let ids = |batch: Vec<Trade>| batch.iter().map(|t| t.trade_id).collect();
        batches.into_iter().map(ids).collect()
    }

    fn append(f: &NamedTempFile, ids: std::ops::Range<u64>) {
        let (mut wal, _) = Wal::open(f.path(), FsyncPolicy::EveryWrite).unwrap();
        let trades: Vec<Trade> = ids.map(sample_trade).collect();
        wal.append(&trades).unwrap();
    }

    #[test]
    fn a_reopened_log_has_every_batch() {
        let f = NamedTempFile::new();
        assert!(batches(&f).is_empty());
        append(&f, 0..3);
        append(&f, 3..5);
        assert_eq!(batches(&f), [vec![0, 1, 2], vec![3, 4]]);
    }

    #[test]
    fn bytes_written_tracks_correctly() {
        let f = NamedTempFile::new();
        let (mut wal, _) = Wal::open(f.path(), FsyncPolicy::Never).unwrap();
        assert_eq!(wal.bytes_written(), 0);
        let trades: Vec<Trade> = (0..10).map(sample_trade).collect();
        wal.append(&trades).unwrap();
        // 8 byte header + 10 * 38 bytes payload
        assert_eq!(wal.bytes_written(), 8 + 10 * 38);
        wal.truncate().unwrap();
        assert_eq!(wal.bytes_written(), 0);
    }

    #[test]
    fn a_crash_during_an_append_loses_that_append_only() {
        let f = NamedTempFile::new();
        append(&f, 0..2);
        let last = std::fs::read(f.path()).unwrap().len();
        append(&f, 2..4);
        let whole = std::fs::read(f.path()).unwrap();

        let mut torn = Vec::new();
        for at in last..whole.len() {
            // The file ends early.
            torn.push(whole[..at].to_vec());
            // It has its full length, but not all of the data arrived: the
            // end is missing, or the beginning, or one byte is wrong.
            let mut end = whole.clone();
            end[at..].fill(0);
            torn.push(end);
            let mut start = whole.clone();
            start[last..=at].fill(0);
            torn.push(start);
            let mut one = whole.clone();
            one[at] ^= 0x10;
            torn.push(one);
        }
        for bytes in torn.into_iter().filter(|bytes| *bytes != whole) {
            std::fs::write(f.path(), &bytes).unwrap();
            // Eight zero bytes read as an empty batch, which does no harm.
            let read = |f| -> Vec<u64> { batches(f).concat() };
            assert_eq!(read(&f), [0, 1], "{bytes:?}");
            // The next append can be read back, too.
            append(&f, 4..6);
            assert_eq!(read(&f), [0, 1, 4, 5], "{bytes:?}");
        }
    }

    #[test]
    fn damage_before_the_last_record_is_an_error() {
        let f = NamedTempFile::new();
        append(&f, 0..2);
        let last = std::fs::read(f.path()).unwrap().len();
        append(&f, 2..4);
        let whole = std::fs::read(f.path()).unwrap();
        for bit in 0..last * 8 {
            let mut bad = whole.clone();
            bad[bit / 8] ^= 1 << (bit % 8);
            std::fs::write(f.path(), &bad).unwrap();
            assert!(
                matches!(
                    Wal::open(f.path(), FsyncPolicy::Never),
                    Err(Error::WalDamaged { offset: 0 })
                ),
                "bit {bit}"
            );
            assert_eq!(std::fs::read(f.path()).unwrap(), bad, "file changed");
        }
    }

    #[test]
    fn after_a_failed_append_nothing_is_written_until_the_log_is_emptied() {
        let f = NamedTempFile::new();
        append(&f, 0..1);
        let (mut wal, _) = Wal::open(f.path(), FsyncPolicy::EveryWrite).unwrap();
        let trades = [sample_trade(1)];

        let writable = std::mem::replace(&mut wal.file, File::open(f.path()).unwrap());
        assert!(matches!(wal.append(&trades), Err(Error::Io(_))));
        wal.file = writable;
        assert!(matches!(wal.append(&trades), Err(Error::WalBroken)));

        wal.truncate().unwrap();
        wal.append(&trades).unwrap();
        assert_eq!(batches(&f), [[1]]);
    }
}
