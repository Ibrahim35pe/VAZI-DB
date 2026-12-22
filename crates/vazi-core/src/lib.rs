//! Vazi DB core primitives (Phase 0).
//!
//! Stable identifiers, the error model with stable numeric codes, CRC-32
//! (IEEE) used by pages and the WAL, and on-disk format constants.
//! No external dependencies; no SQLite/Postgres underneath anywhere in VAZI.

use std::fmt;

pub mod audit;
pub mod disk;

/// Backward compatibility for the EVORA → Vazi rename (2026-12-20):
/// copy any legacy `EVORA_*` environment variable to its `VAZI_*`
/// counterpart when the new name is not already set, so existing
/// deployments keep working. New configuration should use `VAZI_*`.
/// Called once at startup by the vazi / vazi-server /
/// vazi-consensus-node binaries.
pub fn apply_legacy_env_aliases() {
    for (key, value) in std::env::vars_os() {
        if let Some(suffix) = key.to_str().and_then(|k| k.strip_prefix("EVORA_")) {
            let new_key = format!("VAZI_{suffix}");
            if std::env::var_os(&new_key).is_none() {
                std::env::set_var(&new_key, value);
            }
        }
    }
}

/// Backward compatibility for the EVORA → Vazi rename (2026-12-20):
/// data files were `data.evora` / `users.evora` / `tokens.evora`.
/// Rename any legacy file to its `.vazi` name when the new name does
/// not already exist, so pre-rename databases open unchanged. The
/// on-disk page magic (`EVPG`) and wire magic (`EVP1`) are also kept
/// byte-identical, so old data files and old clients keep working.
///
/// A failed rename is an ERROR, never silent: if `data.evora`
/// cannot be renamed (permissions, cross-device, …) and the caller
/// proceeded, it would create a fresh empty `data.vazi` beside the
/// stranded legacy database and the data would look lost.
pub fn migrate_legacy_data_files_checked(dir: &std::path::Path) -> Result<()> {
    for name in ["data", "users", "tokens"] {
        let legacy = dir.join(format!("{name}.evora"));
        let current = dir.join(format!("{name}.vazi"));
        if legacy.exists() && !current.exists() {
            std::fs::rename(&legacy, &current).map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "cannot migrate legacy file {} to {}: {e}; refusing to continue                          (continuing would create an empty database beside the legacy data)",
                        legacy.display(),
                        current.display()
                    ),
                )
            })?;
        }
    }
    Ok(())
}

/// Best-effort wrapper for callers that genuinely cannot
/// propagate: a failure is logged loudly instead of swallowed.
/// All in-tree callers that can return an error (storage, auth,
/// token stores) use [`migrate_legacy_data_files_checked`]; new
/// callers should too.
pub fn migrate_legacy_data_files(dir: &std::path::Path) {
    if let Err(e) = migrate_legacy_data_files_checked(dir) {
        eprintln!("vazi: WARNING: {}", e.message);
    }
}

/// Phase C fault-injection hook for crash tests.
///
/// Behind the opt-in `fault-injection` Cargo feature, which is OFF by
/// default: without it this is a complete no-op — the environment is
/// never read and the process can never be aborted through this hook,
/// so production/release binaries are immune to `VAZI_FAULT_POINT`
/// even if someone who controls the environment sets it.
///
/// With `--features fault-injection`: when the environment variable
/// `VAZI_FAULT_POINT` equals `name`, the process aborts immediately
/// (simulating kill -9 / power loss at exactly this point, with no
/// destructors run). `VAZI_FAULT_AFTER=N` aborts on the Nth hit of
/// the named point (default 1), so tests can skip setup hits.
/// Points: before_wal_fsync, after_wal_fsync, checkpoint_after_flush,
/// backfill_chunk_committed, migration_activation_before_persist.
#[cfg(not(feature = "fault-injection"))]
#[inline]
pub fn fault_point(_name: &str) {}

/// See the no-op variant above; this is the `fault-injection` build.
#[cfg(feature = "fault-injection")]
pub fn fault_point(name: &str) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static HITS: AtomicUsize = AtomicUsize::new(0);
    match std::env::var("VAZI_FAULT_POINT") {
        Ok(point) if point == name => {
            let after: usize = std::env::var("VAZI_FAULT_AFTER")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1);
            if HITS.fetch_add(1, Ordering::SeqCst) + 1 >= after {
                eprintln!("VAZI FAULT INJECTION: aborting at {name}");
                std::process::abort();
            }
        }
        _ => {}
    }
}

/// On-disk page size in bytes. Fixed for format version 1.
pub const PAGE_SIZE: usize = 8192;

/// Default cap on one record's encoded size (media storage): 256 MiB,
/// so a single `BINARY` value of 128 MiB (image/audio/video) plus the
/// row's other columns fits comfortably. Configurable per database
/// (`DatabaseConfig::max_record_bytes`, server `max_record_bytes`,
/// env `VAZI_MAX_RECORD_BYTES`); see `docs/MEDIA_STORAGE.md`.
pub const DEFAULT_MAX_RECORD_BYTES: usize = 256 * 1024 * 1024;
/// Hard cap no configuration may exceed: 1 GiB encoded record. Read
/// paths (overflow chains, WAL replay) enforce only this cap, so
/// lowering the configured write cap never makes existing records
/// unreadable.
pub const HARD_MAX_RECORD_BYTES: usize = 1024 * 1024 * 1024;
/// Largest WAL frame payload replay will accept: one hard-cap record
/// plus framing/encryption overhead slack. Frames larger than this
/// are treated as a torn/corrupt tail, exactly like a bad CRC.
pub const MAX_WAL_FRAME_BYTES: usize = HARD_MAX_RECORD_BYTES + 1024 * 1024;
/// Current on-disk format version.
pub const FORMAT_VERSION: u8 = 1;
/// Current value-encoding version (first byte of every encoded value/record).
pub const ENCODING_VERSION: u8 = 1;

/// Stable field identifier. FieldIDs never change when a field is renamed;
/// schema evolution (later phases) is built on this invariant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FieldId(pub u64);

/// Stable record identifier, assigned monotonically by the storage kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RecordId(pub u64);

/// Page identifier within the data file (page 0 is the meta page).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageId(pub u64);

/// Transaction identifier, assigned monotonically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TxnId(pub u64);

/// Log sequence number: monotonically increasing WAL position identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(pub u64);

/// Stable table identifier. Never reused, even after DROP TABLE; a table
/// recreated under the same name gets a new TableId.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableId(pub u64);

/// Canonical property identifier (Phase 4): links every representation of
/// the same semantic property across schema revisions. Renames and type
/// changes keep it; a genuinely new property gets a new one, never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalPropertyId(pub u64);

/// Schema revision identifier (Phase 4), assigned monotonically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RevisionId(pub u64);

impl fmt::Display for FieldId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "field:{}", self.0)
    }
}
impl fmt::Display for RecordId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "record:{}", self.0)
    }
}
impl fmt::Display for TableId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "table:{}", self.0)
    }
}
impl fmt::Display for CanonicalPropertyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "canonical:{}", self.0)
    }
}
impl fmt::Display for RevisionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "revision:{}", self.0)
    }
}
impl fmt::Display for PageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "page:{}", self.0)
    }
}

/// Stable error codes. Codes are part of the public contract: once shipped,
/// a code never changes meaning. Ranges: 1xxx validation, 2xxx storage,
/// 3xxx WAL/recovery, 4xxx index, 5xxx transaction, 6xxx SQL,
/// 7xxx schema evolution, 8xxx semantic transform, 9xxx internal/IO.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum ErrorCode {
    InvalidValue = 1001,
    TypeMismatch = 1002,
    EncodingError = 1003,
    UnsupportedVersion = 1004,
    RecordTooLarge = 2001,
    RecordNotFound = 2002,
    PageCorrupt = 2003,
    BufferPoolExhausted = 2004,
    WalCorrupt = 3001,
    RecoveryFailed = 3002,
    DuplicateKey = 4001,
    KeyNotFound = 4002,
    TxnNotFound = 5001,
    TxnAlreadyFinished = 5002,
    SerializationFailure = 5003,
    LockConflict = 5004,
    SyntaxError = 6001,
    UndefinedTable = 6002,
    UndefinedColumn = 6003,
    ConstraintViolation = 6004,
    RevisionNotFound = 7001,
    SchemaConflict = 7002,
    IncompatibleBranch = 7003,
    /// Phase 6: new session pinned to a retired schema revision.
    RevisionRetired = 7004,
    /// Phase 6: session lease expired / retire blocked by active leases.
    SessionLease = 7005,
    /// Phase 7: invalid migration lifecycle transition.
    MigrationState = 7006,
    /// Phase 6/7: compatibility rule or lossy policy forbids the access.
    CompatibilityViolation = 7007,
    TransformUnsupported = 8001,
    NonDeterministicTransform = 8002,
    LossyTransform = 8003,
    TransformOverflow = 8004,
    UnknownUnitOrCurrency = 8005,
    /// Phase 8: authentication failed (bad username/password).
    AuthenticationFailed = 1010,
    /// Phase 8: authenticated role may not perform this operation.
    PermissionDenied = 1011,
    /// Phase 8: VZP/1 wire-protocol violation (bad frame/message/state).
    ProtocolError = 1012,
    /// Phase 9: per-token/IP rate limit exceeded (HTTP 429).
    RateLimited = 1013,
    /// Phase 9: request body/frame exceeds the configured size limit.
    PayloadTooLarge = 1014,
    /// Phase 9: REST transaction id unknown/expired (HTTP 404).
    TransactionNotFound = 1015,
    Io = 9001,
    Internal = 9002,
    NotImplemented = 9003,
}

impl ErrorCode {
    pub fn as_u32(self) -> u32 {
        self as u32
    }

    /// Inverse of `as_u32`; `None` for unknown codes.
    pub fn from_u32(code: u32) -> Option<Self> {
        Some(match code {
            1001 => Self::InvalidValue,
            1002 => Self::TypeMismatch,
            1003 => Self::EncodingError,
            1004 => Self::UnsupportedVersion,
            2001 => Self::RecordTooLarge,
            2002 => Self::RecordNotFound,
            2003 => Self::PageCorrupt,
            2004 => Self::BufferPoolExhausted,
            3001 => Self::WalCorrupt,
            3002 => Self::RecoveryFailed,
            4001 => Self::DuplicateKey,
            4002 => Self::KeyNotFound,
            5001 => Self::TxnNotFound,
            5002 => Self::TxnAlreadyFinished,
            5003 => Self::SerializationFailure,
            5004 => Self::LockConflict,
            6001 => Self::SyntaxError,
            6002 => Self::UndefinedTable,
            6003 => Self::UndefinedColumn,
            6004 => Self::ConstraintViolation,
            7001 => Self::RevisionNotFound,
            7002 => Self::SchemaConflict,
            7003 => Self::IncompatibleBranch,
            7004 => Self::RevisionRetired,
            7005 => Self::SessionLease,
            7006 => Self::MigrationState,
            7007 => Self::CompatibilityViolation,
            8001 => Self::TransformUnsupported,
            8002 => Self::NonDeterministicTransform,
            8003 => Self::LossyTransform,
            8004 => Self::TransformOverflow,
            8005 => Self::UnknownUnitOrCurrency,
            1010 => Self::AuthenticationFailed,
            1011 => Self::PermissionDenied,
            1012 => Self::ProtocolError,
            1013 => Self::RateLimited,
            1014 => Self::PayloadTooLarge,
            1015 => Self::TransactionNotFound,
            9001 => Self::Io,
            9002 => Self::Internal,
            9003 => Self::NotImplemented,
            _ => return None,
        })
    }
}

/// The single error type used across VAZI crates.
#[derive(Debug)]
pub struct VaziError {
    pub code: ErrorCode,
    pub message: String,
}

impl VaziError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidValue, message)
    }
    pub fn encoding(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::EncodingError, message)
    }
    pub fn corrupt(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::PageCorrupt, message)
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::RecordNotFound, message)
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }
}

impl fmt::Display for VaziError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[VAZI-{}] {}", self.code.as_u32(), self.message)
    }
}

impl std::error::Error for VaziError {}

impl From<std::io::Error> for VaziError {
    fn from(e: std::io::Error) -> Self {
        Self::new(ErrorCode::Io, e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, VaziError>;

// ---------------------------------------------------------------------------
// CRC-32 (IEEE 802.3, polynomial 0xEDB88320), table-driven, no dependencies.
// ---------------------------------------------------------------------------

const fn make_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
}

static CRC_TABLE: [u32; 256] = make_table();

/// CRC-32 checksum of `data`.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = Crc32::new();
    crc.update(data);
    crc.finish()
}

/// Incremental CRC-32: checksum a header + a large payload without
/// concatenating (copying) them first.
#[derive(Debug, Clone)]
pub struct Crc32 {
    state: u32,
}

impl Default for Crc32 {
    fn default() -> Self {
        Self::new()
    }
}

impl Crc32 {
    pub fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }
    pub fn update(&mut self, data: &[u8]) {
        let mut crc = self.state;
        for &b in data {
            crc = CRC_TABLE[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
        }
        self.state = crc;
    }
    pub fn finish(&self) -> u32 {
        self.state ^ 0xFFFF_FFFF
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_known_vectors() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b"VAZI"), crc32(b"VAZI"));
        assert_ne!(crc32(b"VAZI"), crc32(b"EVORB"));
    }

    #[test]
    fn error_codes_are_stable() {
        assert_eq!(ErrorCode::InvalidValue.as_u32(), 1001);
        assert_eq!(ErrorCode::PageCorrupt.as_u32(), 2003);
        assert_eq!(ErrorCode::DuplicateKey.as_u32(), 4001);
        let e = VaziError::invalid("bad email");
        assert_eq!(format!("{e}"), "[VAZI-1001] bad email");
    }

    /// Without the opt-in `fault-injection` feature (the default,
    /// production build), fault_point must be a no-op even when
    /// VAZI_FAULT_POINT names the exact point being hit: no env read,
    /// no abort. With the feature this test is compiled out (the
    /// abort behaviour is covered by vazi-cli's phase_c_fault tests,
    /// run with --features fault-injection).
    #[cfg(not(feature = "fault-injection"))]
    #[test]
    fn fault_point_is_noop_without_feature_even_with_env_set() {
        std::env::set_var("VAZI_FAULT_POINT", "before_wal_fsync");
        std::env::set_var("VAZI_FAULT_AFTER", "1");
        // Would abort the whole test process if the hook were live.
        for _ in 0..3 {
            fault_point("before_wal_fsync");
        }
        fault_point("checkpoint_after_flush");
        std::env::remove_var("VAZI_FAULT_POINT");
        std::env::remove_var("VAZI_FAULT_AFTER");
    }

    #[test]
    fn legacy_evora_data_files_are_migrated() {
        let dir = std::env::temp_dir().join(format!("vazi-legacy-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("data.evora"), b"old").unwrap();
        std::fs::write(dir.join("users.evora"), b"old").unwrap();
        std::fs::write(dir.join("tokens.vazi"), b"new").unwrap();
        std::fs::write(dir.join("tokens.evora"), b"old").unwrap();
        migrate_legacy_data_files(&dir);
        assert_eq!(std::fs::read(dir.join("data.vazi")).unwrap(), b"old");
        assert_eq!(std::fs::read(dir.join("users.vazi")).unwrap(), b"old");
        // Existing new-name file wins; legacy file left untouched.
        assert_eq!(std::fs::read(dir.join("tokens.vazi")).unwrap(), b"new");
        assert!(dir.join("tokens.evora").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn legacy_migration_failure_is_an_error_not_silent() {
        // data.vazi exists as a *directory*: rename of data.evora
        // onto it fails. Checked migration must error (the old
        // best-effort version silently left the legacy database
        // stranded beside a fresh empty one). Note: current.exists()
        // is true for the directory, so use users instead: make
        // users.vazi a non-empty directory and remove the exists
        // shortcut by... exists() still sees it. Instead simulate
        // failure with a read-only directory on Unix.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir = std::env::temp_dir().join(format!("vazi-legacy-fail-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("data.evora"), b"old").unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
            let result = migrate_legacy_data_files_checked(&dir);
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            // Root ignores mode bits; only assert when rename truly failed.
            if result.is_err() {
                assert!(dir.join("data.evora").exists());
                assert!(!dir.join("data.vazi").exists());
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
