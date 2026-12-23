//! What a Raft node must remember across a restart, on disk.
//!
//! - `hardstate.json`: the term, the vote and the snapshot boundary. Small, and
//!   replaced as a whole when one of them changes.
//! - `raft.log`: the log entries, one frame each, all integers little-endian:
//!
//! ```text
//! [len: u32] [crc32: u32] [term: u64] [index: u64] [payload: len bytes]
//! ```
//!
//! The checksum covers term, index and payload. New entries are appended, so
//! saving a write costs the same however long the log is. The file is replaced
//! as a whole only when entries go away: a new leader overwrote uncommitted
//! ones, or the log was compacted.
//!
//! Before December 22, 2026 the entries were inside `hardstate.json`, which was
//! rewritten for every one of them. Such a file is still read.

use std::io::{Error, ErrorKind, Result};
use std::path::{Path, PathBuf};

use tokio::fs::{self, File, OpenOptions};
use tokio::io::AsyncWriteExt;

use raft::{Entry, HardState, LogIndex, Term};

const FRAME_HEADER_LEN: usize = 4 + 4 + 8 + 8;

pub struct RaftStore {
    dir: PathBuf,
    /// What `hardstate.json` holds. Its `log` is always empty.
    state: HardState,
    /// `raft.log`, open for appending.
    file: File,
    /// Which entries `raft.log` holds.
    saved: Option<Saved>,
}

/// The entries `first..=last`. Two logs that have the same term at one index
/// are the same up to there (Raft's log matching property), so comparing the
/// last entry is enough to know that the ones before it are still right.
#[derive(Debug, PartialEq)]
struct Saved {
    first: LogIndex,
    last: LogIndex,
    last_term: Term,
}

impl RaftStore {
    /// Opens the store in `dir` and returns what an earlier run saved there,
    /// or the default state if there was none.
    ///
    /// Anything unreadable is an error. A node that started over with an empty
    /// log and no vote could vote twice in a term, or help elect a leader that
    /// is missing committed entries.
    pub async fn open(dir: &Path) -> Result<(Self, HardState)> {
        fs::create_dir_all(dir).await?;
        let mut state: HardState = match read_if_exists(&dir.join("hardstate.json")).await? {
            Some(bytes) => serde_json::from_slice(&bytes)?,
            None => HardState::default(),
        };
        let old_format = std::mem::take(&mut state.log);

        let path = dir.join("raft.log");
        let (mut log, intact) = match read_if_exists(&path).await? {
            Some(bytes) => read_log(&bytes)?,
            None => (Vec::new(), 0),
        };
        // `save` writes the state first, so after a crash the log can still
        // have entries from before a new snapshot.
        log.retain(|e| e.index > state.snapshot_index);
        if log
            .first()
            .is_some_and(|e| e.index != state.snapshot_index + 1)
        {
            log.clear();
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        // Drop a frame that a crash cut short, so that the next one follows
        // the last whole one.
        file.set_len(intact as u64).await?;
        file.sync_all().await?;
        let mut store = RaftStore {
            dir: dir.to_path_buf(),
            state,
            file,
            saved: None,
        };
        if log.is_empty() && !old_format.is_empty() {
            log = old_format;
            store.replace_log(&log).await?;
        }
        store.saved = Saved::of(&log);
        let hard_state = HardState {
            log,
            ..store.state.clone()
        };
        Ok((store, hard_state))
    }

    /// Makes `hs` durable. After an error the store must not be used again.
    pub async fn save(&mut self, mut hs: HardState) -> Result<()> {
        let log = std::mem::take(&mut hs.log);
        if hs != self.state {
            write_atomic(&self.dir.join("hardstate.json"), &serde_json::to_vec(&hs)?).await?;
            self.state = hs;
        }

        let now = Saved::of(&log);
        if now == self.saved {
            return Ok(());
        }
        // The entries after the saved ones, if the saved ones are all still there.
        let added = match (&self.saved, &now) {
            (None, Some(_)) => Some(&log[..]),
            (Some(saved), Some(now)) if saved.first == now.first => {
                let last = (saved.last - saved.first) as usize;
                log.get(last)
                    .filter(|e| e.term == saved.last_term)
                    .map(|_| &log[last + 1..])
            }
            _ => None,
        };
        match added {
            Some(entries) => {
                self.file.write_all(&frames(entries)?).await?;
                self.file.flush().await?;
                self.file.sync_data().await?;
            }
            None => self.replace_log(&log).await?,
        }
        self.saved = now;
        Ok(())
    }

    async fn replace_log(&mut self, log: &[Entry]) -> Result<()> {
        let path = self.dir.join("raft.log");
        write_atomic(&path, &frames(log)?).await?;
        self.file = OpenOptions::new().append(true).open(&path).await?;
        Ok(())
    }
}

impl Saved {
    fn of(log: &[Entry]) -> Option<Self> {
        Some(Saved {
            first: log.first()?.index,
            last: log.last()?.index,
            last_term: log.last()?.term,
        })
    }
}

fn frames(entries: &[Entry]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for e in entries {
        let len = u32::try_from(e.payload.len())
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "raft log entry over 4 GiB"))?;
        out.extend_from_slice(&len.to_le_bytes());
        let crc_at = out.len();
        out.extend_from_slice(&[0; 4]);
        out.extend_from_slice(&e.term.to_le_bytes());
        out.extend_from_slice(&e.index.to_le_bytes());
        out.extend_from_slice(&e.payload);
        let crc = crc32fast::hash(&out[crc_at + 4..]);
        out[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
    }
    Ok(out)
}

/// Reads whole frames from the start of `bytes`. Returns the entries and how
/// many bytes they took.
///
/// A crash can cut the last frame short or leave only part of its bytes on
/// disk. Nobody was told that entry was saved, so it is left out. A bad frame
/// with more frames after it is damage, and an error. (One case slips through:
/// if the damage makes a frame's length reach past the end of the file, it
/// looks like a frame that was cut short.)
fn read_log(bytes: &[u8]) -> Result<(Vec<Entry>, usize)> {
    let mut entries = Vec::new();
    let mut pos = 0;
    while let Some(header) = bytes[pos..].first_chunk::<FRAME_HEADER_LEN>() {
        let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let crc = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
        let end = pos + FRAME_HEADER_LEN + len;
        let Some(checked) = bytes.get(pos + 8..end) else {
            break;
        };
        if crc32fast::hash(checked) != crc {
            if end == bytes.len() {
                break;
            }
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("raft.log is damaged at byte {pos}"),
            ));
        }
        let int = |at: usize| u64::from_le_bytes(std::array::from_fn(|i| checked[at + i]));
        entries.push(Entry {
            term: int(0),
            index: int(8),
            payload: checked[16..].to_vec(),
        });
        pos = end;
    }
    Ok((entries, pos))
}

pub(crate) async fn read_if_exists(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Replaces `path` with `bytes` so that a crash leaves either the old file or
/// the new one: write a temporary file, sync it, rename it, sync the directory.
pub(crate) async fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp).await?;
    file.write_all(bytes).await?;
    file.flush().await?;
    file.sync_all().await?;
    fs::rename(&tmp, path).await?;
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        File::open(dir).await?.sync_all().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);
    impl TempDir {
        fn new() -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let n = N.fetch_add(1, Ordering::Relaxed);
            let name = format!("tickdb_raft_store_{}_{n}", std::process::id());
            let dir = std::env::temp_dir().join(name);
            std::fs::create_dir_all(&dir).unwrap();
            TempDir(dir)
        }
        fn log(&self) -> PathBuf {
            self.0.join("raft.log")
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn entry(index: LogIndex, term: Term) -> Entry {
        Entry {
            term,
            index,
            payload: format!("entry {index} of term {term}").into_bytes(),
        }
    }

    fn state(log: Vec<Entry>) -> HardState {
        HardState {
            current_term: 9,
            voted_for: Some(1),
            log,
            ..HardState::default()
        }
    }

    #[tokio::test]
    async fn appending_does_not_rewrite_the_log() {
        let dir = TempDir::new();
        let (mut store, empty) = RaftStore::open(&dir.0).await.unwrap();
        assert_eq!(empty, HardState::default());

        let mut log: Vec<Entry> = (1..=100).map(|i| entry(i, 1)).collect();
        store.save(state(log.clone())).await.unwrap();
        let before = std::fs::read(dir.log()).unwrap();
        log.push(entry(101, 1));
        store.save(state(log.clone())).await.unwrap();
        let after = std::fs::read(dir.log()).unwrap();
        assert_eq!(after[..before.len()], before);
        let one_frame = FRAME_HEADER_LEN + log[100].payload.len();
        assert_eq!(after.len(), before.len() + one_frame);

        assert_eq!(RaftStore::open(&dir.0).await.unwrap().1, state(log));
    }

    #[tokio::test]
    async fn a_log_cut_short_anywhere_in_its_last_entry_keeps_the_others() {
        let dir = TempDir::new();
        let log: Vec<Entry> = (1..=3).map(|i| entry(i, 1)).collect();
        let (mut store, _) = RaftStore::open(&dir.0).await.unwrap();
        store.save(state(log.clone())).await.unwrap();
        let whole = std::fs::read(dir.log()).unwrap();
        let last = FRAME_HEADER_LEN + log[2].payload.len();

        for cut in 1..=last {
            std::fs::write(dir.log(), &whole[..whole.len() - cut]).unwrap();
            let (mut store, read) = RaftStore::open(&dir.0).await.unwrap();
            assert_eq!(read, state(log[..2].to_vec()), "{cut} bytes missing");
            // And the log goes on properly from there.
            store.save(state(log.clone())).await.unwrap();
            assert_eq!(std::fs::read(dir.log()).unwrap(), whole);
        }
        // The right length, but the last bytes never reached the disk.
        let mut zeros = whole.clone();
        zeros[whole.len() - 5..].fill(0);
        std::fs::write(dir.log(), &zeros).unwrap();
        let (_, read) = RaftStore::open(&dir.0).await.unwrap();
        assert_eq!(read, state(log[..2].to_vec()));
    }

    #[tokio::test]
    async fn damage_is_an_error_and_not_a_fresh_start() {
        let dir = TempDir::new();
        let (mut store, _) = RaftStore::open(&dir.0).await.unwrap();
        let log = (1..=3).map(|i| entry(i, 1)).collect();
        store.save(state(log)).await.unwrap();

        let good = std::fs::read(dir.log()).unwrap();
        let mut bad = good.clone();
        bad[FRAME_HEADER_LEN + 2] ^= 1; // in the first entry's payload
        std::fs::write(dir.log(), bad).unwrap();
        assert!(RaftStore::open(&dir.0).await.is_err());

        std::fs::write(dir.log(), good).unwrap();
        std::fs::write(dir.0.join("hardstate.json"), "{").unwrap();
        assert!(RaftStore::open(&dir.0).await.is_err());
    }

    #[tokio::test]
    async fn a_hardstate_file_with_the_log_inside_is_still_read() {
        let dir = TempDir::new();
        let old = state((1..=5).map(|i| entry(i, 2)).collect());
        let json = serde_json::to_vec(&old).unwrap();
        std::fs::write(dir.0.join("hardstate.json"), json).unwrap();
        for _ in 0..2 {
            let (mut store, read) = RaftStore::open(&dir.0).await.unwrap();
            assert_eq!(read, old);
            store.save(old.clone()).await.unwrap();
        }
    }

    #[derive(Debug, Clone)]
    enum Step {
        Append(u8),
        /// A new leader's entry replaces everything from this far back.
        Overwrite(u8),
        /// The log is compacted, all but this many entries.
        Compact(u8),
        Restart,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (1u8..4).prop_map(Step::Append),
            2 => (1u8..6).prop_map(Step::Overwrite),
            1 => (0u8..4).prop_map(Step::Compact),
            2 => Just(Step::Restart),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Whatever happens to the log, a restart gives back what was saved last.
        #[test]
        fn prop_restart_returns_the_last_saved_state(steps in prop::collection::vec(step(), 1..25)) {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            runtime.block_on(async {
                let dir = TempDir::new();
                let (mut store, mut hs) = RaftStore::open(&dir.0).await.unwrap();
                for step in steps {
                    match step {
                        Step::Append(n) => {
                            for _ in 0..n {
                                let index = hs.snapshot_index + hs.log.len() as u64 + 1;
                                hs.log.push(entry(index, hs.current_term));
                            }
                        }
                        Step::Overwrite(back) => {
                            hs.current_term += 1;
                            hs.log.truncate(hs.log.len().saturating_sub(back as usize));
                            let index = hs.snapshot_index + hs.log.len() as u64 + 1;
                            hs.log.push(entry(index, hs.current_term));
                        }
                        Step::Compact(keep) => {
                            let gone = hs.log.len().saturating_sub(keep as usize);
                            if let Some(last) = hs.log.drain(..gone).next_back() {
                                hs.snapshot_index = last.index;
                                hs.snapshot_term = last.term;
                            }
                        }
                        Step::Restart => {
                            let (reopened, read) = RaftStore::open(&dir.0).await.unwrap();
                            assert_eq!(read, hs);
                            store = reopened;
                        }
                    }
                    store.save(hs.clone()).await.unwrap();
                }
                assert_eq!(RaftStore::open(&dir.0).await.unwrap().1, hs);
            });
        }
    }
}
