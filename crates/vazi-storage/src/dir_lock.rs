//! Multi-process data-directory lock (operations hardening).
//!
//! Exactly one *process* may have a data directory open at a time.
//! The lock is an advisory `flock(2)` (Unix) on `<data_dir>/vazi.lock`,
//! held for as long as any [`crate::Database`] (or an offline
//! conversion such as encrypt/decrypt/rotate-key) is alive in the
//! holding process. `flock` locks are released by the kernel when the
//! holding process dies — clean shutdown, crash, or `kill -9` alike —
//! so there is no stale-lock cleanup to get wrong: if the lock can be
//! taken, no live process holds the directory. The lock file itself
//! remains in the directory and records the holder's pid
//! (`pid=<pid>`) purely so a refused opener can name the holder.
//!
//! In-process double-open: opening the same directory twice in one
//! process was historically tolerated (embedded use, tests), so
//! acquisitions are reference-counted per canonical path within the
//! process and only the first one takes the OS lock. That preserves
//! existing embedded behaviour while still excluding every *other*
//! process. Two handles in one process still share the directory at
//! their own risk, exactly as before; the lock does not make that
//! safe, it only stops cross-process corruption (e.g. two servers, or
//! a CLI conversion racing a running server).
//!
//! Non-Unix fallback: no `flock` in std, so the lock file is created
//! with `create_new` and removed on release. A crash then leaves a
//! stale lock file that an operator must delete manually after
//! confirming no process is using the directory — documented, and the
//! refusal error says so. (Vazi's supported server platforms are
//! Unix; this fallback exists so the crate still builds elsewhere.)
//!
//! No new dependency: `flock` is called through a small `extern "C"`
//! declaration, the same std-only FFI pattern the server already uses
//! for signal handlers.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use vazi_core::{ErrorCode, Result, VaziError};

/// Lock file name inside the data directory.
pub const LOCK_FILE_NAME: &str = "vazi.lock";

struct LockEntry {
    count: usize,
    // Kept open for the lifetime of the entry: closing it (when the
    // refcount reaches zero) is what releases the flock.
    #[allow(dead_code)]
    file: File,
}

fn registry() -> &'static Mutex<HashMap<PathBuf, LockEntry>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, LockEntry>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// RAII guard for the data-directory lock. Dropping the last guard
/// for a directory in this process releases the OS lock.
pub struct DataDirLock {
    key: PathBuf,
}

impl std::fmt::Debug for DataDirLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataDirLock")
            .field("dir", &self.key)
            .finish()
    }
}

/// Pid recorded in `<dir>/vazi.lock`, if any. This is diagnostic
/// only: after a crash the file (and its pid) outlives the lock.
pub fn holder_pid(dir: &Path) -> Option<u32> {
    let text = std::fs::read_to_string(dir.join(LOCK_FILE_NAME)).ok()?;
    text.lines()
        .find_map(|line| line.strip_prefix("pid="))
        .and_then(|pid| pid.trim().parse().ok())
}

#[cfg(unix)]
fn try_flock(file: &File) -> std::io::Result<bool> {
    use std::os::unix::io::AsRawFd;
    extern "C" {
        fn flock(fd: i32, operation: i32) -> i32;
    }
    const LOCK_EX: i32 = 2;
    const LOCK_NB: i32 = 4;
    let rc = unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) };
    if rc == 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    // EWOULDBLOCK (== EAGAIN on Linux) means another process holds it.
    if err.kind() == std::io::ErrorKind::WouldBlock {
        Ok(false)
    } else {
        Err(err)
    }
}

impl DataDirLock {
    /// Acquire the exclusive lock for `dir` (created if missing).
    /// Fails with [`ErrorCode::LockConflict`] naming the holder pid
    /// when another process has the directory open.
    pub fn acquire(dir: &Path) -> Result<DataDirLock> {
        Self::acquire_inner(dir, None)
    }

    fn acquire_inner(dir: &Path, exclusive_what: Option<&str>) -> Result<DataDirLock> {
        std::fs::create_dir_all(dir)?;
        let key = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        let mut reg = registry().lock().unwrap();
        if let Some(entry) = reg.get_mut(&key) {
            if let Some(what) = exclusive_what {
                return Err(VaziError::new(
                    ErrorCode::LockConflict,
                    format!(
                        "data directory {} is already open in this process (holder pid {}); \
                         refusing to {what} on it twice",
                        dir.display(),
                        std::process::id()
                    ),
                ));
            }
            entry.count += 1;
            return Ok(DataDirLock { key });
        }
        let lock_path = key.join(LOCK_FILE_NAME);
        let file = open_lock_file(&lock_path, dir)?;
        // Record our pid for the next refused opener. Best-effort:
        // the flock, not this text, is the lock.
        let mut writer = &file;
        let _ = writer.seek(SeekFrom::Start(0));
        let _ = writer.set_len(0);
        let _ = writeln!(writer, "pid={}", std::process::id());
        let _ = writer.sync_all();
        reg.insert(key.clone(), LockEntry { count: 1, file });
        Ok(DataDirLock { key })
    }

    /// Like [`DataDirLock::acquire`], but also refuses when *this*
    /// process already holds the directory. Used by the server and
    /// by offline conversions (encrypt/decrypt/rotate-key), where a
    /// second opener in the same process is a bug, not embedded use:
    /// two servers on one directory must fail even in one process.
    /// The holder may still open the database itself afterwards
    /// (that acquisition is reference-counted as usual).
    pub fn acquire_exclusive(dir: &Path, what: &str) -> Result<DataDirLock> {
        Self::acquire_inner(dir, Some(what))
    }

    pub fn dir(&self) -> &Path {
        &self.key
    }
}

#[cfg(unix)]
fn open_lock_file(lock_path: &Path, dir: &Path) -> Result<File> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)?;
    if try_flock(&file)? {
        return Ok(file);
    }
    // Someone else holds it; read the recorded pid for the message.
    let mut text = String::new();
    let mut reader = &file;
    let _ = reader.seek(SeekFrom::Start(0));
    let _ = reader.read_to_string(&mut text);
    let holder = text
        .lines()
        .find_map(|line| line.strip_prefix("pid="))
        .map(|pid| format!(" (holder pid {})", pid.trim()))
        .unwrap_or_default();
    Err(VaziError::new(
        ErrorCode::LockConflict,
        format!(
            "data directory {} is already open by another process{holder}; \
             stop that server/process first (one process per data directory)",
            dir.display()
        ),
    ))
}

#[cfg(not(unix))]
fn open_lock_file(lock_path: &Path, dir: &Path) -> Result<File> {
    match std::fs::OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(lock_path)
    {
        Ok(file) => Ok(file),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let holder = holder_pid(dir)
                .map(|pid| format!(" (holder pid {pid})"))
                .unwrap_or_default();
            Err(VaziError::new(
                ErrorCode::LockConflict,
                format!(
                    "data directory {} is already open by another process{holder}; \
                     stop that server/process first (one process per data directory). \
                     If no process is using it, a previous crash left a stale {} file: \
                     delete it manually to recover",
                    dir.display(),
                    LOCK_FILE_NAME
                ),
            ))
        }
        Err(e) => Err(e.into()),
    }
}

impl Drop for DataDirLock {
    fn drop(&mut self) {
        let mut reg = registry().lock().unwrap();
        if let Some(entry) = reg.get_mut(&self.key) {
            entry.count -= 1;
            if entry.count == 0 {
                // Removing the entry closes the file, releasing the
                // flock. On non-Unix the lock file itself must go.
                let entry = reg.remove(&self.key).unwrap();
                drop(entry);
                #[cfg(not(unix))]
                let _ = std::fs::remove_file(self.key.join(LOCK_FILE_NAME));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "vazi-dirlock-test-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn in_process_refcount_and_release() {
        let dir = temp_dir("refcount");
        let a = DataDirLock::acquire(&dir).unwrap();
        // Same process, same dir (also via a non-canonical spelling):
        // tolerated by design, refcounted.
        let b = DataDirLock::acquire(&dir.join(".")).unwrap();
        assert_eq!(holder_pid(&dir), Some(std::process::id()));
        drop(a);
        // Still held by b: a raw flock attempt from a fresh fd in
        // this process must fail (flock conflicts across open file
        // descriptions even within one process).
        #[cfg(unix)]
        {
            let file = File::open(dir.join(LOCK_FILE_NAME)).unwrap();
            assert!(!try_flock(&file).unwrap(), "lock must still be held");
        }
        drop(b);
        #[cfg(unix)]
        {
            let file = File::open(dir.join(LOCK_FILE_NAME)).unwrap();
            assert!(try_flock(&file).unwrap(), "lock released after last drop");
        }
        // And re-acquiring works.
        let _c = DataDirLock::acquire(&dir).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
