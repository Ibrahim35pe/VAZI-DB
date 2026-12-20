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

use crate::page;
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

/// Owns the data file: random-access verified page reads/writes.
pub struct PageManager {
    file: File,
    path: PathBuf,
    page_count: u64,
    key: Option<AeadKey>,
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
        let page_count = match (&key, &existing) {
            (Some(key), Some(header)) => {
                header.verify_key(key)?;
                if len < ENC_HEADER_SIZE || !(len - ENC_HEADER_SIZE).is_multiple_of(ENC_PAGE_SLOT) {
                    return Err(VaziError::corrupt(format!(
                        "encrypted data file length {len} is not header + whole page slots"
                    )));
                }
                (len - ENC_HEADER_SIZE) / ENC_PAGE_SLOT
            }
            (Some(key), None) => {
                if len != 0 {
                    return Err(VaziError::new(
                        ErrorCode::AuthenticationFailed,
                        "encryption key supplied but data file is plaintext; convert it first (vazi database encrypt) instead of mixing modes",
                    ));
                }
                let header = new_header.ok_or_else(|| {
                    VaziError::internal("creating an encrypted data file needs a header (salt)")
                })?;
                file.seek(SeekFrom::Start(0))?;
                file.write_all(&header.encode(key)?)?;
                file.sync_all()?;
                0
            }
            (None, Some(_)) => {
                return Err(VaziError::new(
                    ErrorCode::AuthenticationFailed,
                    "database is encrypted at rest but no passphrase/key was supplied (set VAZI_ENCRYPTION_PASSPHRASE)",
                ));
            }
            (None, None) => {
                if len % PAGE_SIZE as u64 != 0 {
                    return Err(VaziError::corrupt(format!(
                        "data file length {len} is not a multiple of page size {PAGE_SIZE}"
                    )));
                }
                len / PAGE_SIZE as u64
            }
        };
        Ok(Self {
            file,
            path: path.to_path_buf(),
            page_count,
            key,
        })
    }

    pub fn is_encrypted(&self) -> bool {
        self.key.is_some()
    }

    fn slot_offset(&self, id: PageId) -> u64 {
        match &self.key {
            Some(_) => ENC_HEADER_SIZE + id.0 * ENC_PAGE_SLOT,
            None => id.0 * PAGE_SIZE as u64,
        }
    }

    pub fn page_count(&self) -> u64 {
        self.page_count
    }

    pub fn path(&self) -> &Path {
        &self.path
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
        match &self.key {
            Some(key) => {
                let mut sealed = vec![0u8; ENC_PAGE_SLOT as usize];
                self.file.seek(SeekFrom::Start(self.slot_offset(id)))?;
                self.file.read_exact(&mut sealed)?;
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
                self.file.seek(SeekFrom::Start(self.slot_offset(id)))?;
                self.file.read_exact(&mut buf)?;
                Ok(buf)
            }
        }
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
        self.file.seek(SeekFrom::Start(self.slot_offset(id)))?;
        self.file.write_all(&on_disk)?;
        if id.0 >= self.page_count {
            self.page_count = id.0 + 1;
        }
        Ok(())
    }

    /// Extend the file by one zero page and return its id. The page content
    /// is supplied later through the buffer pool; a crash before that leaves
    /// a zero page, which recovery treats as empty.
    pub fn allocate_page(&mut self) -> Result<PageId> {
        let id = PageId(self.page_count);
        // Encrypted: a sealed zero page (a raw zero slot would fail
        // AEAD); plaintext: a zero page, as before.
        let on_disk = match &self.key {
            Some(key) => vazi_crypto::seal(key, &page_aad(id), &vec![0u8; PAGE_SIZE])?,
            None => vec![0u8; PAGE_SIZE],
        };
        self.file.seek(SeekFrom::Start(self.slot_offset(id)))?;
        self.file.write_all(&on_disk)?;
        self.page_count += 1;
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
            let new_len = match &self.key {
                Some(_) => ENC_HEADER_SIZE + pages * ENC_PAGE_SLOT,
                None => pages * PAGE_SIZE as u64,
            };
            self.file.set_len(new_len)?;
            self.page_count = pages;
            self.file.sync_all()?;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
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
            self.pm.write_page(victim, &frame.data)?;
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
    pub fn flush_all(&mut self) -> Result<()> {
        let dirty: Vec<PageId> = self
            .frames
            .iter()
            .filter(|(_, f)| f.dirty)
            .map(|(id, _)| *id)
            .collect();
        for id in dirty {
            self.flush_page(id)?;
        }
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

    pub fn dirty_count(&self) -> usize {
        self.frames.values().filter(|f| f.dirty).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::PageType;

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
}
