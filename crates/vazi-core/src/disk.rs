//! Disk-space reporting for metrics/health/diagnostics (Phase B).
//!
//! Linux: `statvfs(2)` via FFI (no external crate). The glibc
//! `struct statvfs` begins with six `unsigned long` fields
//! (f_bsize, f_frsize, f_blocks, f_bfree, f_bavail, f_files), stable
//! across Linux architectures; we allocate an oversized buffer and
//! read only those. Other platforms return None (reported as null in
//! metrics, never fabricated).

use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSpace {
    pub total_bytes: u64,
    pub free_bytes: u64,
    /// Bytes available to unprivileged users (f_bavail).
    pub available_bytes: u64,
}

impl DiskSpace {
    pub fn used_percent(&self) -> u64 {
        if self.total_bytes == 0 {
            return 0;
        }
        (self.total_bytes.saturating_sub(self.available_bytes) * 100) / self.total_bytes
    }
}

#[cfg(target_os = "linux")]
pub fn disk_space(path: &Path) -> Option<DiskSpace> {
    use std::os::unix::ffi::OsStrExt;
    let mut c_path = path.as_os_str().as_bytes().to_vec();
    c_path.push(0);
    // Oversized zeroed buffer for struct statvfs.
    let mut buf = [0u64; 32];
    extern "C" {
        fn statvfs(path: *const u8, buf: *mut u64) -> i32;
    }
    let rc = unsafe { statvfs(c_path.as_ptr(), buf.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    let frsize = buf[1];
    if frsize == 0 {
        return None;
    }
    Some(DiskSpace {
        total_bytes: buf[2].saturating_mul(frsize),
        free_bytes: buf[3].saturating_mul(frsize),
        available_bytes: buf[4].saturating_mul(frsize),
    })
}

#[cfg(not(target_os = "linux"))]
pub fn disk_space(_path: &Path) -> Option<DiskSpace> {
    None
}

/// Total size of files directly inside a directory (data-dir usage).
pub fn dir_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    total += meta.len();
                }
            }
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_space_reports_sane_numbers() {
        if let Some(space) = disk_space(Path::new("/")) {
            assert!(space.total_bytes > 0);
            assert!(space.available_bytes <= space.total_bytes);
            assert!(space.used_percent() <= 100);
        }
        assert!(disk_space(Path::new("/nonexistent-vazi-path-xyz")).is_none());
    }
}
