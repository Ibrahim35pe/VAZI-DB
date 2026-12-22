//! Page manager (data file) + buffer pool (Phase 1).
//!
//! Phase B encryption at rest (opt-in): an encrypted data file starts
//! with a 256-byte header (`EVORA-ENC-DB1` (legacy magic, kept for compatibility), KDF salt + Argon2 params,
//! and a sealed key-check blob) followed by fixed 8220-byte page slots,
//! each `nonce || ChaCha20-Poly1305(page) || tag` with AAD bound to the
//! page id. The buffer pool and everything above it only ever see
//! plaintext 8192-byte pages. Opening an encrypted file without the
//! key, or a plaintext file with one, fails closed.
//!
//! Buffer pool: fixed frame capacity, pin/unpin counts, dirty tracking and
//! LRU eviction of unpinned frames (dirty victims are written back first).
//! If every frame is pinned, fetching another page fails with
//! `BufferPoolExhausted` instead of silently exceeding the limit.
//!
//! Disk-full discipline (all-or-nothing page writes): extending the
//! data file first *reserves* the new slot (`fallocate` on Linux,
//! `set_len` elsewhere) so an out-of-space failure happens before any
//! page bytes are written; a write that still fails part-way is
//! rolled back — an extending write truncates back to the last good
//! file length, an in-place overwrite restores the previous page
//! image. A torn trailing partial page left by an older crash (or a
//! kill mid-write) is truncated at open only after every complete
//! page's CRC (and AEAD tag, when encrypted) verifies, so prior
//! commits are proven intact and the WAL — written and fsynced
//! before any heap apply — replays whatever the partial page held.
//! If any complete page fails verification the open refuses and the
//! file is left untouched: corrupt committed data is never silently
//! accepted or truncated away.

use crate::page::{self, PageType};
use vazi_core::{ErrorCode, PageId, Result, VaziError, PAGE_SIZE};
use vazi_crypto::{AeadKey, Argon2Params};

/// Encrypted data-file header size (bytes before page slot 0).
pub const ENC_HEADER_SIZE: u64 = 256;
const ENC_MAGIC: &[u8; 13] = b"EVORA-ENC-DB1";
const KEY_CHECK_PLAINTEXT: &[u8] = b"evora-encryption-key-check-v1";
/// On-disk size of one encrypted page slot.
pub const ENC_PAGE_SLOT: u64 = (PAGE_SIZE + vazi_crypto::SEAL_OVERHEAD) as u64;

fn page_aad(id: PageId) -> Vec<u8> {
    let mut aad = b"evora-page:".to_vec();
    aad.extend_from_slice(&id.0.to_le_bytes());
    aad
}

/// Parsed encrypted-file header.
#[derive(Debug, Clone)]
pub struct EncHeader {
    pub salt: Vec<u8>,
    pub params: Argon2Params,
    key_check: Vec<u8>,
}

impl EncHeader {
    pub fn new(salt: Vec<u8>, params: Argon2Params) -> Self {
        Self {
            salt,
            params,
            key_check: Vec::new(),
        }
    }

    fn encode(&self, key: &AeadKey) -> Result<Vec<u8>> {
        // Never write a header the reader would reject or misread:
        // salt must fit its 32-byte field (a longer salt used to
        // overwrite the params region / panic), meet the KDF
        // minimum, and params must be in the accepted range. This
        // matters on the raw-key path, where nothing derives a key
        // and invalid config params previously went straight to
        // disk, creating a database that could not be reopened.
        if !(8..=32).contains(&self.salt.len()) {
            return Err(VaziError::invalid(format!(
                "encryption header salt must be 8..=32 bytes, got {}",
                self.salt.len()
            )));
        }
        self.params.validate()?;
        let mut out = vec![0u8; ENC_HEADER_SIZE as usize];
        out[0..13].copy_from_slice(ENC_MAGIC);
        out[13] = self.salt.len() as u8;
        out[14..14 + self.salt.len()].copy_from_slice(&self.salt);
        let base = 14 + 32;
        out[base..base + 4].copy_from_slice(&self.params.m_kib.to_le_bytes());
        out[base + 4..base + 8].copy_from_slice(&self.params.t_cost.to_le_bytes());
        out[base + 8..base + 12].copy_from_slice(&self.params.p_lanes.to_le_bytes());
        let sealed = vazi_crypto::seal(key, b"evora-key-check", KEY_CHECK_PLAINTEXT)?;
        let check_at = base + 12;
        out[check_at..check_at + 2].copy_from_slice(&(sealed.len() as u16).to_le_bytes());
        out[check_at + 2..check_at + 2 + sealed.len()].copy_from_slice(&sealed);
        Ok(out)
    }

    fn decode(raw: &[u8]) -> Result<Option<EncHeader>> {
        if raw.len() < ENC_HEADER_SIZE as usize || &raw[0..13] != ENC_MAGIC {
            return Ok(None);
        }
        let salt_len = raw[13] as usize;
        if salt_len == 0 || salt_len > 32 {
            return Err(VaziError::corrupt(
                "encrypted data file: bad KDF salt length",
            ));
        }
        let salt = raw[14..14 + salt_len].to_vec();
        let base = 14 + 32;
        let u32_at = |off: usize| u32::from_le_bytes(raw[off..off + 4].try_into().unwrap());
        let params = Argon2Params {
            m_kib: u32_at(base),
            t_cost: u32_at(base + 4),
            p_lanes: u32_at(base + 8),
        };
        // Stored KDF parameters are untrusted input, but they are
        // only *used* on the passphrase path, where derive_key
        // validates them (caps) before any allocation/derivation.
        // Rejecting them here would also brick raw-key opens —
        // where salt/params are meaningless — over tampered or
        // legacy header bytes the key-check does not cover. The
        // key-check blob remains the authority for both paths:
        // wrong params derive a wrong key and fail it.
        let check_at = base + 12;
        let sealed_len =
            u16::from_le_bytes(raw[check_at..check_at + 2].try_into().unwrap()) as usize;
        if check_at + 2 + sealed_len > ENC_HEADER_SIZE as usize {
            return Err(VaziError::corrupt(
                "encrypted data file: bad key-check length",
            ));
        }
        Ok(Some(EncHeader {
            salt,
            params,
            key_check: raw[check_at + 2..check_at + 2 + sealed_len].to_vec(),
        }))
    }

    /// Verify a derived/supplied key against the key-check blob.
    pub fn verify_key(&self, key: &AeadKey) -> Result<()> {
        let plain = vazi_crypto::open(key, b"evora-key-check", &self.key_check).map_err(|_| {
            VaziError::new(
                ErrorCode::AuthenticationFailed,
                "wrong encryption passphrase/key for this database (key check failed)",
            )
        })?;
        if plain != KEY_CHECK_PLAINTEXT {
            return Err(VaziError::corrupt(
                "encrypted data file: key check mismatch",
            ));
        }
        Ok(())
    }
}

/// Read the encryption header of a data file, if it is encrypted.
pub fn read_enc_header(path: &Path) -> Result<Option<EncHeader>> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut raw = vec![0u8; ENC_HEADER_SIZE as usize];
    let mut filled = 0;
    while filled < raw.len() {
        let n = file.read(&mut raw[filled..])?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    EncHeader::decode(&raw[..filled])
}
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Byte offset of page `id`'s on-disk slot.
fn slot_offset_for(encrypted: bool, id: PageId) -> u64 {
    if encrypted {
        ENC_HEADER_SIZE + id.0 * ENC_PAGE_SLOT
    } else {
        id.0 * PAGE_SIZE as u64
    }
}

/// Read one page slot and return the plaintext page image
/// (AEAD-opened when encrypted; page CRC is the caller's check).
fn read_slot(file: &mut File, key: Option<&AeadKey>, id: PageId) -> Result<Vec<u8>> {
    match key {
        Some(key) => {
            let mut sealed = vec![0u8; ENC_PAGE_SLOT as usize];
            file.seek(SeekFrom::Start(slot_offset_for(true, id)))?;
            file.read_exact(&mut sealed)?;
            vazi_crypto::open(key, &page_aad(id), &sealed).map_err(|e| {
                VaziError::new(
                    ErrorCode::PageCorrupt,
                    format!(
                        "page {} failed AEAD authentication (tampered or wrong key): {}",
                        id.0, e.message
                    ),
                )
            })
        }
        None => {
            let mut buf = vec![0u8; PAGE_SIZE];
            file.seek(SeekFrom::Start(slot_offset_for(false, id)))?;
            file.read_exact(&mut buf)?;
            Ok(buf)
        }
    }
}

/// Prove every complete page in the file is intact before a torn
/// trailing partial page is truncated away at open. Dual meta: at
/// least one meta copy must be CRC-valid — the primary (page 0) or
/// the alternate meta page (a Meta page carrying the dual-meta
/// marker) — so a corrupt/torn copy does not block recovery from
/// the healthy one; if both copies are unreadable the open refuses
/// (unless every page is zero: a fresh database whose first meta
/// flush tore, holding no commits). Every non-meta complete page
/// must be all-zero (allocated, never written) or CRC-valid (AEAD-
/// valid too when encrypted). The one exception mirrors the open
/// scan: a plaintext Index page with a bad CRC is derived data the
/// caller quarantines and rebuilds, so it does not block recovery.
/// An encrypted page that fails AEAD cannot be classified, so only
/// page 0 gets the meta-copy exemption there; a corrupt encrypted
/// alternate copy plus a torn tail refuses conservatively rather
/// than risk truncating over corrupt heap data. Returns the reason
/// on failure.
fn verify_complete_pages(
    file: &mut File,
    key: Option<&AeadKey>,
    page_count: u64,
) -> std::result::Result<(), String> {
    let mut primary_ok = false;
    let mut alt_ok = false;
    let mut any_nonzero = false;
    let mut meta_err: Option<String> = None;
    let mut other_err: Option<String> = None;
    for pid in 0..page_count {
        let id = PageId(pid);
        let img = match read_slot(file, key, id) {
            Ok(img) => img,
            Err(e) => {
                any_nonzero = true;
                if pid == 0 {
                    meta_err.get_or_insert(e.message);
                } else {
                    other_err.get_or_insert(e.message);
                }
                continue;
            }
        };
        if page::is_zero_page(&img) {
            continue;
        }
        any_nonzero = true;
        match page::verify(&img, id) {
            Ok(()) => match page::page_type(&img) {
                Ok(PageType::Meta) if pid == 0 => primary_ok = true,
                Ok(PageType::Meta) if page::has_dual_meta_marker(&img) => alt_ok = true,
                Ok(PageType::Meta) => {
                    meta_err.get_or_insert_with(|| {
                        format!("page {pid}: meta page without dual-meta marker")
                    });
                }
                _ if pid == 0 => {
                    meta_err.get_or_insert_with(|| "page 0 is not a meta page".to_string());
                }
                _ => {}
            },
            Err(e) => {
                if key.is_none() && matches!(page::page_type(&img), Ok(PageType::Index)) {
                    continue; // derived index page: quarantined at open
                }
                let is_meta_copy = pid == 0
                    || (matches!(page::page_type(&img), Ok(PageType::Meta))
                        && page::has_dual_meta_marker(&img));
                if is_meta_copy {
                    meta_err.get_or_insert(e.message);
                } else {
                    other_err.get_or_insert(e.message);
                }
            }
        }
    }
    if let Some(reason) = other_err {
        return Err(reason);
    }
    if primary_ok || alt_ok || !any_nonzero {
        return Ok(());
    }
    Err(format!(
        "both meta copies are unreadable ({})",
        meta_err.unwrap_or_else(|| "meta page missing".to_string())
    ))
}

/// Owns the data file: random-access verified page reads/writes.
pub struct PageManager {
    file: File,
    path: PathBuf,
    page_count: u64,
    key: Option<AeadKey>,
    /// Bytes of torn trailing partial page truncated at open
    /// (0 = clean open). See the module disk-full discipline.
    recovered_torn_bytes: u64,
    /// Test-only fault injection: after this many more bytes are
    /// written, page writes fail with ENOSPC mid-write (a partial
    /// write, like RLIMIT_FSIZE / a full disk).
    #[cfg(test)]
    write_budget: Option<u64>,
}

impl PageManager {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_key(path, None, None)
    }

    /// Open with optional encryption. `new_header` (salt + KDF params)
    /// is required to create a fresh encrypted file; for an existing
    /// encrypted file the header is read from disk and `key` verified
    /// against it. Mismatches (key for plaintext file, no key for
    /// encrypted file) are errors — never a silent fallback.
    pub fn open_with_key(
        path: &Path,
        key: Option<AeadKey>,
        new_header: Option<EncHeader>,
    ) -> Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        let len = file.metadata()?.len();
        let existing = read_enc_header(path)?;
        let mut recovered_torn_bytes: u64 = 0;
        // Truncate a torn trailing partial slot, but only after
        // every complete page verifies (see verify_complete_pages):
        // the partial slot was never a complete page, and any
        // committed transaction that needed it is WAL-backed
        // (commit fsyncs the WAL before heap apply; checkpoint
        // truncates the WAL only after a fully successful flush),
        // so replay restores it. If verification fails, refuse to
        // open and leave the file exactly as found.
        let recover_torn_tail = |file: &mut File,
                                 key: Option<&AeadKey>,
                                 whole_pages: u64,
                                 whole_len: u64,
                                 torn: u64|
         -> Result<u64> {
            if torn == 0 {
                return Ok(0);
            }
            verify_complete_pages(file, key, whole_pages).map_err(|reason| {
                VaziError::corrupt(format!(
                    "data file has a torn trailing partial page ({torn} bytes) and \
                     complete pages do not verify ({reason}); refusing to open or \
                     truncate — restore from backup"
                ))
            })?;
            file.set_len(whole_len)
                .map_err(|e| vazi_wal::io_context("truncating torn trailing partial page", e))?;
            file.sync_all().map_err(|e| {
                vazi_wal::io_context("syncing data file after torn-tail recovery", e)
            })?;
            Ok(torn)
        };
        let page_count = match (&key, &existing) {
            (Some(key), Some(header)) => {
                header.verify_key(key)?;
                // Header is present (>= ENC_HEADER_SIZE by decode).
                let body = len - ENC_HEADER_SIZE;
                let whole = body / ENC_PAGE_SLOT;
                let torn = body % ENC_PAGE_SLOT;
                recovered_torn_bytes = recover_torn_tail(
                    &mut file,
                    Some(key),
                    whole,
                    ENC_HEADER_SIZE + whole * ENC_PAGE_SLOT,
                    torn,
                )?;
                whole
            }
            (Some(key), None) => {
                if len != 0 {
                    // A torn fresh header (< ENC_HEADER_SIZE bytes
                    // starting with the encryption magic) holds no
                    // page and no commits: reset it and create the
                    // header below. Anything else is a plaintext
                    // file — never mix modes.
                    let mut prefix = vec![0u8; len.min(ENC_MAGIC.len() as u64) as usize];
                    file.seek(SeekFrom::Start(0))?;
                    file.read_exact(&mut prefix)?;
                    if len < ENC_HEADER_SIZE && prefix == ENC_MAGIC[..prefix.len()] {
                        file.set_len(0).map_err(|e| {
                            vazi_wal::io_context("resetting torn encryption header", e)
                        })?;
                        recovered_torn_bytes = len;
                    } else {
                        return Err(VaziError::new(
                            ErrorCode::AuthenticationFailed,
                            "encryption key supplied but data file is plaintext; convert it first (vazi database encrypt) instead of mixing modes",
                        ));
                    }
                }
                let header = new_header.ok_or_else(|| {
                    VaziError::internal("creating an encrypted data file needs a header (salt)")
                })?;
                let encoded = header.encode(key)?;
                let write_header = |file: &mut File| -> std::io::Result<()> {
                    file.seek(SeekFrom::Start(0))?;
                    file.write_all(&encoded)?;
                    file.sync_all()
                };
                if let Err(e) = write_header(&mut file) {
                    let _ = file.set_len(0);
                    return Err(vazi_wal::io_context(
                        "writing encrypted data file header",
                        e,
                    ));
                }
                0
            }
            (None, Some(_)) => {
                return Err(VaziError::new(
                    ErrorCode::AuthenticationFailed,
                    "database is encrypted at rest but no passphrase/key was supplied (set VAZI_ENCRYPTION_PASSPHRASE)",
                ));
            }
            (None, None) => {
                let whole = len / PAGE_SIZE as u64;
                let torn = len % PAGE_SIZE as u64;
                recovered_torn_bytes =
                    recover_torn_tail(&mut file, None, whole, whole * PAGE_SIZE as u64, torn)?;
                whole
            }
        };
        Ok(Self {
            file,
            path: path.to_path_buf(),
            page_count,
            key,
            recovered_torn_bytes,
            #[cfg(test)]
            write_budget: None,
        })
    }

    pub fn is_encrypted(&self) -> bool {
        self.key.is_some()
    }

    fn slot_offset(&self, id: PageId) -> u64 {
        slot_offset_for(self.key.is_some(), id)
    }

    fn slot_len(&self) -> u64 {
        if self.key.is_some() {
            ENC_PAGE_SLOT
        } else {
            PAGE_SIZE as u64
        }
    }

    /// Current logical file length (header + whole slots). The file
    /// is never left at any other length by a failed write.
    fn file_len(&self) -> u64 {
        let header = if self.key.is_some() {
            ENC_HEADER_SIZE
        } else {
            0
        };
        header + self.page_count * self.slot_len()
    }

    pub fn page_count(&self) -> u64 {
        self.page_count
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Torn trailing partial-page bytes truncated at open (0 = the
    /// file was clean). Nonzero means a previous write tore and
    /// recovery proved the complete pages intact before truncating.
    pub fn recovered_torn_bytes(&self) -> u64 {
        self.recovered_torn_bytes
    }

    /// Read and verify a page. All-zero pages (allocated, never written
    /// before a crash) are returned as zeros for the caller to interpret.
    pub fn read_page(&mut self, id: PageId) -> Result<Vec<u8>> {
        if id.0 >= self.page_count {
            return Err(VaziError::corrupt(format!(
                "page {} out of range (file has {} pages)",
                id.0, self.page_count
            )));
        }
        let buf = self.read_raw_page(id)?;
        if !page::is_zero_page(&buf) {
            page::verify(&buf, id)?;
        }
        Ok(buf)
    }

    fn read_raw_page(&mut self, id: PageId) -> Result<Vec<u8>> {
        read_slot(&mut self.file, self.key.as_ref(), id)
    }

    /// Raw on-disk slot bytes (sealed when encrypted), for restoring
    /// the previous image after a partial in-place overwrite.
    fn read_raw_slot(&mut self, id: PageId) -> std::io::Result<Vec<u8>> {
        let mut buf = vec![0u8; self.slot_len() as usize];
        self.file.seek(SeekFrom::Start(self.slot_offset(id)))?;
        self.file.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Reserve space up to `end` before extending the file, so an
    /// out-of-space failure surfaces *before* any page bytes are
    /// written. Linux `fallocate` truly allocates the blocks (and
    /// fails cleanly with ENOSPC/EFBIG, leaving the length
    /// unchanged); filesystems without it, and other platforms,
    /// fall back to `set_len`, which at least fails cleanly under a
    /// file-size limit instead of tearing a page. On any failure
    /// the file is truncated back to its previous length.
    fn reserve_space(&mut self, end: u64) -> Result<()> {
        let old_len = self.file_len();
        debug_assert!(end > old_len);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            extern "C" {
                fn fallocate(fd: i32, mode: i32, offset: i64, len: i64) -> i32;
            }
            // SAFETY: plain libc call on our own open fd; mode 0
            // allocates and extends the file size to offset+len.
            let rc = unsafe {
                fallocate(
                    self.file.as_raw_fd(),
                    0,
                    old_len as i64,
                    (end - old_len) as i64,
                )
            };
            if rc == 0 {
                return Ok(());
            }
            let e = std::io::Error::last_os_error();
            // EOPNOTSUPP / ENOSYS: filesystem cannot fallocate
            // (e.g. some tmpfs/overlay setups) — fall through to
            // set_len. Real space errors fail here, untouched.
            if !matches!(e.raw_os_error(), Some(95) | Some(38)) {
                let _ = self.file.set_len(old_len);
                return Err(vazi_wal::io_context("reserving space for new page", e));
            }
        }
        if let Err(e) = self.file.set_len(end) {
            let _ = self.file.set_len(old_len);
            return Err(vazi_wal::io_context("reserving space for new page", e));
        }
        Ok(())
    }

    /// One slot write with the test fault-injection budget applied.
    fn write_slot_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(budget) = self.write_budget {
            if (bytes.len() as u64) > budget {
                if budget > 0 {
                    self.file.write_all(&bytes[..budget as usize])?;
                }
                self.write_budget = Some(0);
                return Err(std::io::Error::from_raw_os_error(28)); // ENOSPC
            }
            self.write_budget = Some(budget - bytes.len() as u64);
        }
        self.file.write_all(bytes)
    }

    /// All-or-nothing slot write. Extending writes reserve space
    /// first and truncate back to the last good length on failure;
    /// in-place overwrites snapshot the previous slot image and
    /// restore it on failure (a partial overwrite under a
    /// file-size limit otherwise corrupts a committed page — the
    /// restore only rewrites bytes the failed write could have
    /// touched, which are within the limit by construction).
    /// `page_count` advances only on success.
    fn write_slot(&mut self, id: PageId, on_disk: &[u8]) -> Result<()> {
        debug_assert_eq!(on_disk.len() as u64, self.slot_len());
        let offset = self.slot_offset(id);
        let end = offset + on_disk.len() as u64;
        let old_len = self.file_len();
        let extending = end > old_len;
        let previous = if extending {
            self.reserve_space(end)?;
            None
        } else {
            Some(
                self.read_raw_slot(id)
                    .map_err(|e| vazi_wal::io_context("reading page before overwrite", e))?,
            )
        };
        let attempt = (|| -> std::io::Result<()> {
            self.file.seek(SeekFrom::Start(offset))?;
            self.write_slot_bytes(on_disk)
        })();
        if let Err(e) = attempt {
            if extending {
                let _ = self.file.set_len(old_len);
            } else if let Some(previous) = &previous {
                // Best-effort restore of the previous image; the
                // original error is the one reported. If even the
                // restore tears (power loss), the page CRC fails at
                // open and recovery refuses rather than accepting
                // corrupt committed data.
                let _ = self.file.seek(SeekFrom::Start(offset));
                let _ = self.file.write_all(previous);
            }
            let _ = self.file.seek(SeekFrom::Start(old_len));
            return Err(vazi_wal::io_context(&format!("writing page {}", id.0), e));
        }
        if id.0 >= self.page_count {
            self.page_count = id.0 + 1;
        }
        Ok(())
    }

    /// Write a page, finalizing its checksum first.
    pub fn write_page(&mut self, id: PageId, data: &[u8]) -> Result<()> {
        if data.len() != PAGE_SIZE {
            return Err(VaziError::internal("write_page: wrong page size"));
        }
        let mut buf = data.to_vec();
        page::finalize_checksum(&mut buf);
        let on_disk = match &self.key {
            Some(key) => vazi_crypto::seal(key, &page_aad(id), &buf)?,
            None => buf,
        };
        self.write_slot(id, &on_disk)
    }

    /// Extend the file by one zero page and return its id. The page content
    /// is supplied later through the buffer pool; a crash before that leaves
    /// a zero page, which recovery treats as empty. A disk-full failure
    /// leaves the file at its previous whole-page length and consumes
    /// no page id.
    pub fn allocate_page(&mut self) -> Result<PageId> {
        let id = PageId(self.page_count);
        // Encrypted: a sealed zero page (a raw zero slot would fail
        // AEAD); plaintext: a zero page, as before.
        let on_disk = match &self.key {
            Some(key) => vazi_crypto::seal(key, &page_aad(id), &vec![0u8; PAGE_SIZE])?,
            None => vec![0u8; PAGE_SIZE],
        };
        self.write_slot(id, &on_disk)?;
        Ok(id)
    }

    /// Read without checksum verification (recovery classification of
    /// corrupt pages: index pages are derived data and can be rebuilt,
    /// heap/overflow corruption must abort the open).
    pub fn read_page_unverified(&mut self, id: PageId) -> Result<Vec<u8>> {
        if id.0 >= self.page_count {
            return Err(VaziError::corrupt(format!("page {} out of range", id.0)));
        }
        // Encrypted pages are still AEAD-opened here: "unverified"
        // means no page CRC check, not unauthenticated plaintext.
        self.read_raw_page(id)
    }

    /// Truncate the data file to `pages` pages (vacuum shrink).
    pub fn truncate_pages(&mut self, pages: u64) -> Result<()> {
        if pages < self.page_count {
            let header = if self.key.is_some() {
                ENC_HEADER_SIZE
            } else {
                0
            };
            let new_len = header + pages * self.slot_len();
            self.file
                .set_len(new_len)
                .map_err(|e| vazi_wal::io_context("truncating data file", e))?;
            self.page_count = pages;
            self.file
                .sync_all()
                .map_err(|e| vazi_wal::io_context("syncing data file after truncate", e))?;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file
            .sync_all()
            .map_err(|e| vazi_wal::io_context("syncing data file", e))
    }
}

struct Frame {
    data: Vec<u8>,
    dirty: bool,
    pin_count: usize,
    last_used: u64,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct BufferPoolStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub writebacks: u64,
}

pub struct BufferPool {
    pm: PageManager,
    frames: HashMap<PageId, Frame>,
    capacity: usize,
    tick: u64,
    stats: BufferPoolStats,
}

impl BufferPool {
    pub fn new(pm: PageManager, capacity: usize) -> Self {
        Self {
            pm,
            frames: HashMap::new(),
            capacity: capacity.max(1),
            tick: 0,
            stats: BufferPoolStats::default(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn resident(&self) -> usize {
        self.frames.len()
    }
    pub fn stats(&self) -> BufferPoolStats {
        self.stats
    }
    pub fn page_count(&self) -> u64 {
        self.pm.page_count()
    }
    pub fn recovered_torn_bytes(&self) -> u64 {
        self.pm.recovered_torn_bytes()
    }
    pub fn allocate_page(&mut self) -> Result<PageId> {
        self.pm.allocate_page()
    }

    fn touch(&mut self, id: PageId) {
        self.tick += 1;
        let tick = self.tick;
        if let Some(f) = self.frames.get_mut(&id) {
            f.last_used = tick;
        }
    }

    fn evict_one(&mut self) -> Result<()> {
        let victim = self
            .frames
            .iter()
            .filter(|(_, f)| f.pin_count == 0)
            .min_by_key(|(_, f)| f.last_used)
            .map(|(id, _)| *id);
        let victim = victim.ok_or_else(|| {
            VaziError::new(
                ErrorCode::BufferPoolExhausted,
                format!(
                    "buffer pool exhausted: all {} frames are pinned",
                    self.capacity
                ),
            )
        })?;
        let frame = self.frames.remove(&victim).unwrap();
        if frame.dirty {
            if let Err(e) = self.pm.write_page(victim, &frame.data) {
                // Writeback failed (e.g. disk full): the page image
                // is all-or-nothing on disk (see PageManager), and
                // the dirty frame goes back into the pool so the
                // write can be retried after space is freed instead
                // of the dirty data vanishing from memory.
                self.frames.insert(victim, frame);
                return Err(e);
            }
            self.stats.writebacks += 1;
        }
        self.stats.evictions += 1;
        Ok(())
    }

    fn make_room(&mut self) -> Result<()> {
        while self.frames.len() >= self.capacity {
            self.evict_one()?;
        }
        Ok(())
    }

    /// Fetch a page and pin it. Caller must `unpin` when done.
    pub fn fetch(&mut self, id: PageId) -> Result<Vec<u8>> {
        if self.frames.contains_key(&id) {
            self.stats.hits += 1;
            self.touch(id);
            let f = self.frames.get_mut(&id).unwrap();
            f.pin_count += 1;
            return Ok(f.data.clone());
        }
        self.stats.misses += 1;
        self.make_room()?;
        let data = self.pm.read_page(id)?;
        self.tick += 1;
        let tick = self.tick;
        self.frames.insert(
            id,
            Frame {
                data: data.clone(),
                dirty: false,
                pin_count: 1,
                last_used: tick,
            },
        );
        Ok(data)
    }

    /// Fetch a page, pin it for the duration of `f`, and return
    /// `f`'s result without cloning the whole 8 KiB image (the
    /// lazy-version point-read path copies only the record payload).
    /// The closure must not call back into this pool.
    pub fn with_pinned<R>(&mut self, id: PageId, f: impl FnOnce(&[u8]) -> R) -> Result<R> {
        if self.frames.contains_key(&id) {
            self.stats.hits += 1;
            self.touch(id);
        } else {
            self.stats.misses += 1;
            self.make_room()?;
            let data = self.pm.read_page(id)?;
            self.tick += 1;
            let tick = self.tick;
            self.frames.insert(
                id,
                Frame {
                    data,
                    dirty: false,
                    pin_count: 0,
                    last_used: tick,
                },
            );
        }
        let frame = self.frames.get_mut(&id).unwrap();
        frame.pin_count += 1;
        let result = f(&frame.data);
        frame.pin_count = frame.pin_count.saturating_sub(1);
        Ok(result)
    }

    pub fn unpin(&mut self, id: PageId) {
        if let Some(f) = self.frames.get_mut(&id) {
            f.pin_count = f.pin_count.saturating_sub(1);
        }
    }

    /// Replace a resident page's image and mark it dirty. If the page is not
    /// resident it is inserted (evicting if needed).
    pub fn write(&mut self, id: PageId, data: Vec<u8>) -> Result<()> {
        if !self.frames.contains_key(&id) {
            self.make_room()?;
            self.tick += 1;
            let tick = self.tick;
            self.frames.insert(
                id,
                Frame {
                    data,
                    dirty: true,
                    pin_count: 0,
                    last_used: tick,
                },
            );
            return Ok(());
        }
        self.touch(id);
        let f = self.frames.get_mut(&id).unwrap();
        f.data = data;
        f.dirty = true;
        Ok(())
    }

    /// Flush one dirty page to disk (frame stays resident, becomes clean).
    pub fn flush_page(&mut self, id: PageId) -> Result<()> {
        let data = match self.frames.get(&id) {
            Some(f) if f.dirty => f.data.clone(),
            _ => return Ok(()),
        };
        self.pm.write_page(id, &data)?;
        self.stats.writebacks += 1;
        if let Some(f) = self.frames.get_mut(&id) {
            f.dirty = false;
        }
        Ok(())
    }

    /// Flush all dirty pages and fsync the data file (checkpoint step).
    /// Pages flush in id order; on failure (disk full) the pages not
    /// yet flushed stay dirty for a retry after space is freed, and
    /// every page already written is whole (all-or-nothing writes).
    pub fn flush_all(&mut self) -> Result<()> {
        let mut dirty: Vec<PageId> = self
            .frames
            .iter()
            .filter(|(_, f)| f.dirty)
            .map(|(id, _)| *id)
            .collect();
        dirty.sort();
        for id in dirty {
            self.flush_page(id)?;
        }
        self.pm.sync()
    }

    /// fsync the data file without flushing (dual-meta persist
    /// syncs between the alternate and primary copy writes so a
    /// crash can tear at most one of them).
    pub fn sync(&mut self) -> Result<()> {
        self.pm.sync()
    }

    pub fn fetch_unverified(&mut self, id: PageId) -> Result<Vec<u8>> {
        if let Some(f) = self.frames.get(&id) {
            return Ok(f.data.clone());
        }
        self.pm.read_page_unverified(id)
    }

    /// Drop a resident frame without writeback (page freed/truncated;
    /// its on-disk image is either already a Free page or beyond EOF).
    pub fn invalidate(&mut self, id: PageId) {
        self.frames.remove(&id);
    }

    pub fn truncate_to(&mut self, pages: u64) -> Result<()> {
        self.frames.retain(|id, _| id.0 < pages);
        self.pm.truncate_pages(pages)
    }

    /// Test-only: arm the page manager's ENOSPC fault injection.
    #[cfg(test)]
    pub(crate) fn set_write_budget_for_tests(&mut self, budget: Option<u64>) {
        self.pm.write_budget = budget;
    }

    pub fn dirty_count(&self) -> usize {
        self.frames.values().filter(|f| f.dirty).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_pool(name: &str, capacity: usize) -> BufferPool {
        let dir = std::env::temp_dir().join(format!("vazi-bp-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.vazi");
        let _ = std::fs::remove_file(&path);
        BufferPool::new(PageManager::open(&path).unwrap(), capacity)
    }

    #[test]
    fn pin_limit_and_lru_eviction_with_writeback() {
        let mut pool = temp_pool("lru", 2);
        let p0 = pool.allocate_page().unwrap();
        let p1 = pool.allocate_page().unwrap();
        let p2 = pool.allocate_page().unwrap();
        pool.write(p0, page::new_page(p0, PageType::Heap)).unwrap();
        pool.write(p1, page::new_page(p1, PageType::Heap)).unwrap();
        // Pin both frames; fetching a third must fail, not exceed capacity.
        pool.fetch(p0).unwrap();
        pool.fetch(p1).unwrap();
        let err = pool.fetch(p2).unwrap_err();
        assert_eq!(err.code, ErrorCode::BufferPoolExhausted);
        // Unpin p0 (least recently used) -> evicted, dirty page written back.
        pool.unpin(p0);
        pool.unpin(p1);
        let data = pool.fetch(p2).unwrap();
        assert!(page::is_zero_page(&data));
        pool.unpin(p2);
        assert!(pool.stats().evictions >= 1);
        assert!(pool.stats().writebacks >= 1);
        // p0 comes back from disk intact (writeback worked).
        let back = pool.fetch(p0).unwrap();
        page::verify(&back, p0).unwrap();
        pool.unpin(p0);
        assert!(pool.resident() <= 2);
    }

    fn temp_pm(name: &str) -> (PathBuf, PageManager) {
        let dir = std::env::temp_dir().join(format!("vazi-pm-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.vazi");
        let _ = std::fs::remove_file(&path);
        let pm = PageManager::open(&path).unwrap();
        (path, pm)
    }

    #[test]
    fn disk_full_extending_write_rolls_back_to_whole_pages() {
        // Partial write while extending (the reproduced RLIMIT_FSIZE
        // failure): the file must stay at its last whole-page
        // length, no page id is consumed, the error is a clean
        // disk-full, and the retry after freeing space succeeds.
        let (path, mut pm) = temp_pm("extend");
        let p0 = pm.allocate_page().unwrap();
        pm.write_page(p0, &page::new_page(p0, PageType::Meta))
            .unwrap();
        pm.sync().unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), PAGE_SIZE as u64);

        pm.write_budget = Some(3000); // tears 3000 bytes into the new page
        let err = pm.allocate_page().unwrap_err();
        assert!(err.message.contains("disk full"), "got: {}", err.message);
        assert_eq!(pm.page_count(), 1, "failed allocate consumes no page id");
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            PAGE_SIZE as u64,
            "file must not be left at a partial-page length"
        );
        // Prior page intact.
        page::verify(&pm.read_page(p0).unwrap(), p0).unwrap();

        pm.write_budget = None; // space freed
        let p1 = pm.allocate_page().unwrap();
        assert_eq!(p1, PageId(1));
        pm.write_page(p1, &page::new_page(p1, PageType::Heap))
            .unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            2 * PAGE_SIZE as u64
        );
    }

    #[test]
    fn disk_full_inplace_overwrite_restores_previous_page() {
        // Partial overwrite of an existing committed page (the
        // tiny-limit checksum-mismatch variant): the previous image
        // must be restored byte-for-byte, not left torn.
        let (_path, mut pm) = temp_pm("inplace");
        let p0 = pm.allocate_page().unwrap();
        let mut original = page::new_page(p0, PageType::Heap);
        original[100..109].copy_from_slice(b"committed");
        pm.write_page(p0, &original).unwrap();
        pm.sync().unwrap();
        let before = pm.read_page(p0).unwrap();

        let mut replacement = page::new_page(p0, PageType::Heap);
        replacement[100..109].copy_from_slice(b"replaced!");
        pm.write_budget = Some(4000);
        let err = pm.write_page(p0, &replacement).unwrap_err();
        assert!(err.message.contains("disk full"), "got: {}", err.message);
        pm.write_budget = None;
        let after = pm.read_page(p0).unwrap();
        assert_eq!(after, before, "previous committed page must be restored");
        page::verify(&after, p0).unwrap();

        // Retry after space freed lands the new image.
        pm.write_page(p0, &replacement).unwrap();
        assert_eq!(&pm.read_page(p0).unwrap()[100..109], b"replaced!");
    }

    #[test]
    fn torn_trailing_partial_page_truncated_after_crc_proof() {
        // Crafted torn file (crash / older partial write): meta +
        // heap page + 3000 junk bytes. Open truncates the partial
        // page only because both complete pages CRC-verify.
        let (path, mut pm) = temp_pm("torn");
        let p0 = pm.allocate_page().unwrap();
        pm.write_page(p0, &page::new_page(p0, PageType::Meta))
            .unwrap();
        let p1 = pm.allocate_page().unwrap();
        pm.write_page(p1, &page::new_page(p1, PageType::Heap))
            .unwrap();
        pm.sync().unwrap();
        drop(pm);
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0xAB; 3000]).unwrap();
        }
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            2 * PAGE_SIZE as u64 + 3000
        );
        let mut pm = PageManager::open(&path).unwrap();
        assert_eq!(pm.recovered_torn_bytes(), 3000);
        assert_eq!(pm.page_count(), 2);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            2 * PAGE_SIZE as u64
        );
        page::verify(&pm.read_page(p1).unwrap(), p1).unwrap();
    }

    #[test]
    fn torn_tail_with_corrupt_complete_page_refuses_and_leaves_file() {
        // Never silently accept/truncate corrupt committed data: if
        // a complete page fails CRC, open refuses and the file is
        // byte-for-byte untouched for manual repair / restore.
        let (path, mut pm) = temp_pm("torn-corrupt");
        let p0 = pm.allocate_page().unwrap();
        pm.write_page(p0, &page::new_page(p0, PageType::Meta))
            .unwrap();
        let p1 = pm.allocate_page().unwrap();
        pm.write_page(p1, &page::new_page(p1, PageType::Heap))
            .unwrap();
        pm.sync().unwrap();
        drop(pm);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[PAGE_SIZE + 500] ^= 0xFF; // corrupt committed heap page
        bytes.extend_from_slice(&[0xCD; 1234]); // torn trailing partial page
        std::fs::write(&path, &bytes).unwrap();

        let err = match PageManager::open(&path) {
            Ok(_) => panic!("corrupt complete page + torn tail must refuse to open"),
            Err(e) => e,
        };
        assert_eq!(err.code, ErrorCode::PageCorrupt);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "refused open must not modify the file"
        );
    }

    #[test]
    fn encrypted_torn_trailing_slot_recovers_after_aead_proof() {
        let dir = std::env::temp_dir().join(format!("vazi-pm-enc-torn-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.vazi");
        let _ = std::fs::remove_file(&path);
        let key = vazi_crypto::derive_key(
            "diskfull-passphrase",
            b"0123456789abcdef",
            vazi_crypto::Argon2Params::fast_for_tests(),
        )
        .unwrap();
        let header = EncHeader::new(
            b"0123456789abcdef".to_vec(),
            vazi_crypto::Argon2Params::fast_for_tests(),
        );
        let mut pm = PageManager::open_with_key(&path, Some(key.clone()), Some(header)).unwrap();
        let p0 = pm.allocate_page().unwrap();
        pm.write_page(p0, &page::new_page(p0, PageType::Meta))
            .unwrap();
        pm.sync().unwrap();
        drop(pm);
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0xEF; 4000]).unwrap(); // torn encrypted slot
        }
        let mut pm = PageManager::open_with_key(&path, Some(key), None).unwrap();
        assert_eq!(pm.recovered_torn_bytes(), 4000);
        assert_eq!(pm.page_count(), 1);
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            ENC_HEADER_SIZE + ENC_PAGE_SLOT
        );
        page::verify(&pm.read_page(p0).unwrap(), p0).unwrap();
    }
    #[test]
    fn torn_tail_with_corrupt_primary_recovers_via_alt_meta() {
        // Dual meta at the page-manager level: primary corrupt +
        // valid alternate + torn trailing partial page truncates
        // the tail; both copies corrupt refuses, untouched.
        let (path, mut pm) = temp_pm("torn-dual-meta");
        let p0 = pm.allocate_page().unwrap();
        let mut primary = page::new_page(p0, PageType::Meta);
        primary[104..112].copy_from_slice(&1u64.to_le_bytes());
        primary[page::DUAL_META_MARKER_OFFSET..page::DUAL_META_MARKER_OFFSET + 8]
            .copy_from_slice(page::DUAL_META_MARKER);
        pm.write_page(p0, &primary).unwrap();
        let p1 = pm.allocate_page().unwrap();
        let mut alt = page::new_page(p1, PageType::Meta);
        alt[104..112].copy_from_slice(&1u64.to_le_bytes());
        alt[page::DUAL_META_MARKER_OFFSET..page::DUAL_META_MARKER_OFFSET + 8]
            .copy_from_slice(page::DUAL_META_MARKER);
        pm.write_page(p1, &alt).unwrap();
        let p2 = pm.allocate_page().unwrap();
        pm.write_page(p2, &page::new_page(p2, PageType::Heap))
            .unwrap();
        pm.sync().unwrap();
        drop(pm);

        let mut bytes = std::fs::read(&path).unwrap();
        bytes[500] ^= 0xFF; // corrupt primary meta copy
        bytes.extend_from_slice(&[0xAB; 2000]); // torn tail
        std::fs::write(&path, &bytes).unwrap();
        let pm = PageManager::open(&path).unwrap();
        assert_eq!(pm.recovered_torn_bytes(), 2000);
        assert_eq!(pm.page_count(), 3);
        drop(pm);

        // Both copies corrupt + torn tail: refuse, untouched.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[PAGE_SIZE + 500] ^= 0xFF; // corrupt alternate copy
        bytes.extend_from_slice(&[0xCD; 1000]);
        std::fs::write(&path, &bytes).unwrap();
        assert!(PageManager::open(&path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}
