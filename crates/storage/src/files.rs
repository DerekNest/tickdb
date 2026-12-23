//! Writing files so that a crash at any moment leaves the old one or the new
//! one, never a mixture.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

/// Replaces the file at `path`, or creates it. When this returns, the new
/// file survives a power failure.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let mut file = File::create(&tmp)?;
    crash_point()?;
    file.write_all(bytes)?;
    file.sync_all()?;
    crash_point()?;
    fs::rename(&tmp, path)?;
    crash_point()?;
    path.parent().map_or(Ok(()), sync_dir)
}

/// Makes the names in a directory durable: files created in it or renamed
/// into it. Syncing a file does not cover its name.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    // Windows can't open a directory as a file.
    if cfg!(unix) {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

#[cfg(not(test))]
pub(crate) fn crash_point() -> io::Result<()> {
    Ok(())
}

/// A place where tests can make the engine stop, as a crash would.
#[cfg(test)]
pub(crate) fn crash_point() -> io::Result<()> {
    CRASH_AT.with(|left| match left.get() {
        Some(0) => Err(io::Error::other("crash (test)")),
        Some(n) => {
            left.set(Some(n - 1));
            Ok(())
        }
        None => Ok(()),
    })
}

#[cfg(test)]
thread_local! {
    /// How many crash points to pass before stopping at every one.
    pub(crate) static CRASH_AT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}
