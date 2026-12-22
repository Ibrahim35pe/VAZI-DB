//! Streaming blob API: chunked upload/download for large media
//! without materialising the whole value in RAM on either side.
//!
//! Design (see docs/MEDIA_STORAGE.md "Streaming blobs"):
//! - A blob is a standalone object referenced by id (`blob_<32 hex>`);
//!   applications store the id in an ordinary row (e.g. a TEXT
//!   column). There is no foreign-key enforcement and no transaction
//!   spanning a blob commit and a row insert: commit the blob first,
//!   then insert the row; delete the blob explicitly when done.
//! - Uploads are sessions: begin -> PUT sequential chunks (each
//!   request body bounded by the negotiated chunk size, hard cap
//!   [`MAX_CHUNK_SIZE`]) -> commit or abort. Chunks append to a
//!   `.part` file under `<data_dir>/blobs/uploads/`, fsynced before
//!   the session metadata advances, so a crash never leaves metadata
//!   claiming bytes that were not durable. Incomplete uploads expire
//!   after a TTL (env `VAZI_BLOB_UPLOAD_TTL_SECS`, default 3600) and
//!   are swept on server start and on each new upload begin.
//! - Committed blobs live in `<data_dir>/blobs/<id>.blob` with a JSON
//!   metadata sidecar (`<id>.meta.json`): size, chunk size/count,
//!   per-chunk CRC-32 and whole-blob CRC-32, owner, name,
//!   content type. Commit re-reads the file in 64 KiB pieces to
//!   verify size + CRC-32 before publishing; downloads verify the
//!   per-chunk CRC-32 before serving a chunk.
//! - Downloads are chunk- or range-addressed, each response bounded
//!   by [`MAX_CHUNK_SIZE`] bytes. There is deliberately no
//!   single-request whole-blob download: bounded memory per request
//!   is the point of this API. SDK iterators/readers reassemble the
//!   stream client-side, one chunk at a time.
//!
//! Honest limits of this first version:
//! - Blob files are NOT in the WAL and NOT replicated by consensus.
//!   They ARE included in full backups (`vazi backup create`) and
//!   hot backups (committed `*.blob` + `*.meta.json` pairs under
//!   `blobs/` in the backup, checksummed and sealed with the rest;
//!   incomplete uploads under `blobs/uploads/` are never backed
//!   up). Incremental backups and WAL archives do not carry blobs:
//!   a PITR/incremental restore gets the blobs as of the full base
//!   backup, filtered by each blob's stamped `commit_lsn` when a
//!   `--target-lsn` is given (see `commit_upload_at`). Blobs
//!   committed after the base backup are missing from such a
//!   restore, and blobs deleted after the base backup reappear —
//!   there is no deferred-deletion log.
//! - Blob files are plaintext on disk. When encryption at rest is
//!   enabled for the database, the blob endpoints refuse (501)
//!   rather than silently storing media unencrypted next to an
//!   encrypted database.
//! - No per-blob ACLs: any authenticated identity may read committed
//!   blobs (like table data for a read-only role); only the owner
//!   (or an admin) may delete a blob or drive its upload session.
//!   Upload/commit/abort/delete require the readwrite or admin role.
//! - One store-wide lock serialises individual chunk operations
//!   (not whole transfers): concurrent transfers interleave chunk by
//!   chunk, but a single chunk write/read excludes others briefly.
//! - Chunks must arrive sequentially (index == next expected). A
//!   retry of the most recent chunk with identical bytes is
//!   idempotent, which covers the lost-response case; out-of-order
//!   or parallel chunk upload is not supported.

use crate::http::{err, HttpError, Request};
use crate::json::Json;
use crate::{Identity, Shared};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::crypto;
use vazi_protocol::Role;

/// Default negotiated chunk size: 1 MiB per request.
pub const DEFAULT_CHUNK_SIZE: usize = 1024 * 1024;
/// Smallest chunk size a client may negotiate.
pub const MIN_CHUNK_SIZE: usize = 16 * 1024;
/// Hard cap on one chunk request/response body: 8 MiB. This is the
/// per-request memory bound for blob transfer, independent of the
/// (much larger) general HTTP body cap.
pub const MAX_CHUNK_SIZE: usize = 8 * 1024 * 1024;
/// Default maximum committed blob size: 1 GiB
/// (env `VAZI_MAX_BLOB_BYTES`, accepted range 1..=16 GiB).
pub const DEFAULT_MAX_BLOB_BYTES: u64 = 1024 * 1024 * 1024;
const HARD_MAX_BLOB_BYTES: u64 = 16 * 1024 * 1024 * 1024;
/// Default incomplete-upload lifetime: 1 hour
/// (env `VAZI_BLOB_UPLOAD_TTL_SECS`).
pub const DEFAULT_UPLOAD_TTL_SECS: u64 = 3600;
/// Control-plane JSON bodies (begin/commit) are tiny; the HTTP layer
/// caps blob non-chunk bodies at this size before reading them.
pub const MAX_CONTROL_BODY_BYTES: usize = 64 * 1024;
const MAX_LIST: usize = 1000;
const IO_PIECE: usize = 64 * 1024;

// ---------------------------------------------------------------------------
// CRC-32 (IEEE, same polynomial as vazi_core::crc32) with an explicit
// incremental form so SDKs and this module agree byte for byte.
// ---------------------------------------------------------------------------

const fn make_crc_table() -> [u32; 256] {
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

static CRC_TABLE: [u32; 256] = make_crc_table();

pub fn crc32_update(mut state: u32, data: &[u8]) -> u32 {
    for &b in data {
        state = CRC_TABLE[((state ^ b as u32) & 0xFF) as usize] ^ (state >> 8);
    }
    state
}

pub fn crc32(data: &[u8]) -> u32 {
    crc32_update(0xFFFF_FFFF, data) ^ 0xFFFF_FFFF
}

fn crc_hex(crc: u32) -> String {
    format!("{crc:08x}")
}

fn parse_crc_hex(text: &str) -> Result<u32> {
    let t = text.trim();
    if t.len() != 8 || !t.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(VaziError::invalid(format!(
            "crc32 must be 8 hex digits, got {text:?}"
        )));
    }
    u32::from_str_radix(t, 16)
        .map_err(|_| VaziError::invalid(format!("crc32 must be 8 hex digits, got {text:?}")))
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct BlobMeta {
    pub id: String,
    pub owner: String,
    pub name: Option<String>,
    pub content_type: Option<String>,
    pub size: u64,
    pub chunk_size: usize,
    pub chunk_count: u64,
    pub crc32: u32,
    pub chunk_crc32: Vec<u32>,
    pub created_at_micros: i64,
    /// Engine LSN current when the blob was committed (stamped by
    /// the HTTP commit path). Lets PITR restore exclude blobs that
    /// did not exist yet at `--target-lsn`. `None` for blobs
    /// committed before this field existed (or via the unstamped
    /// `commit_upload`): their position on the LSN timeline is
    /// unknown, so PITR keeps them and warns. Serialized only when
    /// present, so older readers see the exact old format.
    pub commit_lsn: Option<u64>,
}

impl BlobMeta {
    pub fn to_json(&self) -> Json {
        let mut fields = vec![
            ("id", Json::str(self.id.clone())),
            ("owner", Json::str(self.owner.clone())),
            (
                "name",
                self.name.clone().map(Json::str).unwrap_or(Json::Null),
            ),
            (
                "content_type",
                self.content_type
                    .clone()
                    .map(Json::str)
                    .unwrap_or(Json::Null),
            ),
            ("size", Json::u64(self.size)),
            ("chunk_size", Json::u64(self.chunk_size as u64)),
            ("chunk_count", Json::u64(self.chunk_count)),
            ("crc32", Json::str(crc_hex(self.crc32))),
            (
                "chunk_crc32",
                Json::Array(
                    self.chunk_crc32
                        .iter()
                        .map(|c| Json::str(crc_hex(*c)))
                        .collect(),
                ),
            ),
            ("created_at_micros", Json::i64(self.created_at_micros)),
        ];
        if let Some(commit_lsn) = self.commit_lsn {
            fields.push(("commit_lsn", Json::u64(commit_lsn)));
        }
        Json::obj(fields)
    }

    fn from_json(json: &Json) -> Result<BlobMeta> {
        let get_str = |key: &str| -> Result<String> {
            json.get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .ok_or_else(|| corrupt(format!("blob metadata missing {key}")))
        };
        let opt_str = |key: &str| -> Option<String> {
            json.get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        };
        let get_u64 = |key: &str| -> Result<u64> {
            json.get(key)
                .and_then(|v| v.as_u64())
                .ok_or_else(|| corrupt(format!("blob metadata missing {key}")))
        };
        let chunk_crc32 = match json.get("chunk_crc32") {
            Some(Json::Array(items)) => items
                .iter()
                .map(|v| {
                    v.as_str()
                        .ok_or_else(|| corrupt("chunk_crc32 entry is not a string".into()))
                        .and_then(parse_crc_hex)
                })
                .collect::<Result<Vec<_>>>()?,
            _ => return Err(corrupt("blob metadata missing chunk_crc32".into())),
        };
        Ok(BlobMeta {
            id: get_str("id")?,
            owner: get_str("owner")?,
            name: opt_str("name"),
            content_type: opt_str("content_type"),
            size: get_u64("size")?,
            chunk_size: get_u64("chunk_size")? as usize,
            chunk_count: get_u64("chunk_count")?,
            crc32: parse_crc_hex(&get_str("crc32")?)?,
            chunk_crc32,
            created_at_micros: json
                .get("created_at_micros")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
            // Absent in metadata written before commit_lsn existed.
            commit_lsn: json.get("commit_lsn").and_then(|v| v.as_u64()),
        })
    }
}

#[derive(Debug, Clone)]
pub struct UploadMeta {
    pub upload_id: String,
    pub blob_id: String,
    pub owner: String,
    pub name: Option<String>,
    pub content_type: Option<String>,
    pub chunk_size: usize,
    pub expected_size: Option<u64>,
    pub expected_crc32: Option<u32>,
    pub received_bytes: u64,
    pub next_chunk: u64,
    pub last_chunk_len: u64,
    pub chunk_crc32: Vec<u32>,
    pub created_at_micros: i64,
    pub expires_at_micros: i64,
}

impl UploadMeta {
    pub fn to_json(&self, max_blob_bytes: u64) -> Json {
        Json::obj(vec![
            ("upload_id", Json::str(self.upload_id.clone())),
            ("blob_id", Json::str(self.blob_id.clone())),
            ("owner", Json::str(self.owner.clone())),
            (
                "name",
                self.name.clone().map(Json::str).unwrap_or(Json::Null),
            ),
            (
                "content_type",
                self.content_type
                    .clone()
                    .map(Json::str)
                    .unwrap_or(Json::Null),
            ),
            ("chunk_size", Json::u64(self.chunk_size as u64)),
            ("max_chunk_size", Json::u64(MAX_CHUNK_SIZE as u64)),
            ("max_blob_bytes", Json::u64(max_blob_bytes)),
            (
                "expected_size",
                self.expected_size.map(Json::u64).unwrap_or(Json::Null),
            ),
            (
                "expected_crc32",
                self.expected_crc32
                    .map(|c| Json::str(crc_hex(c)))
                    .unwrap_or(Json::Null),
            ),
            ("received_bytes", Json::u64(self.received_bytes)),
            ("next_chunk", Json::u64(self.next_chunk)),
            ("created_at_micros", Json::i64(self.created_at_micros)),
            ("expires_at_micros", Json::i64(self.expires_at_micros)),
        ])
    }

    fn to_disk_json(&self) -> Json {
        let mut fields = match self.to_json(0) {
            Json::Object(fields) => fields,
            _ => unreachable!(),
        };
        fields.retain(|(k, _)| k != "max_chunk_size" && k != "max_blob_bytes");
        fields.push(("last_chunk_len".into(), Json::u64(self.last_chunk_len)));
        fields.push((
            "chunk_crc32".into(),
            Json::Array(
                self.chunk_crc32
                    .iter()
                    .map(|c| Json::str(crc_hex(*c)))
                    .collect(),
            ),
        ));
        Json::Object(fields)
    }

    fn from_json(json: &Json) -> Result<UploadMeta> {
        let get_str = |key: &str| -> Result<String> {
            json.get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .ok_or_else(|| corrupt(format!("upload metadata missing {key}")))
        };
        let opt_str = |key: &str| -> Option<String> {
            json.get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        };
        let get_u64 = |key: &str| -> Result<u64> {
            json.get(key)
                .and_then(|v| v.as_u64())
                .ok_or_else(|| corrupt(format!("upload metadata missing {key}")))
        };
        let chunk_crc32 = match json.get("chunk_crc32") {
            Some(Json::Array(items)) => items
                .iter()
                .map(|v| {
                    v.as_str()
                        .ok_or_else(|| corrupt("chunk_crc32 entry is not a string".into()))
                        .and_then(parse_crc_hex)
                })
                .collect::<Result<Vec<_>>>()?,
            _ => Vec::new(),
        };
        Ok(UploadMeta {
            upload_id: get_str("upload_id")?,
            blob_id: get_str("blob_id")?,
            owner: get_str("owner")?,
            name: opt_str("name"),
            content_type: opt_str("content_type"),
            chunk_size: get_u64("chunk_size")? as usize,
            expected_size: json.get("expected_size").and_then(|v| v.as_u64()),
            expected_crc32: match opt_str("expected_crc32") {
                Some(text) => Some(parse_crc_hex(&text)?),
                None => None,
            },
            received_bytes: get_u64("received_bytes")?,
            next_chunk: get_u64("next_chunk")?,
            last_chunk_len: json
                .get("last_chunk_len")
                .and_then(|v| v.as_u64())
                .unwrap_or(0),
            chunk_crc32,
            created_at_micros: json
                .get("created_at_micros")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
            expires_at_micros: json
                .get("expires_at_micros")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
        })
    }
}

fn corrupt(message: String) -> VaziError {
    VaziError::new(ErrorCode::PageCorrupt, message)
}

fn not_found(what: &str, id: &str) -> VaziError {
    VaziError::new(ErrorCode::RecordNotFound, format!("{what} {id} not found"))
}

fn valid_id(id: &str, prefix: &str) -> bool {
    id.len() == prefix.len() + 32
        && id.starts_with(prefix)
        && id[prefix.len()..]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn new_id(prefix: &str) -> Result<String> {
    // Unguessable id (upload/blob ids act as capabilities alongside
    // owner checks): OS RNG only, fail closed.
    let random = crypto::try_random_bytes(16).ok_or_else(|| {
        VaziError::internal("OS RNG unavailable; refusing to mint a blob/upload id")
    })?;
    Ok(format!("{prefix}{}", crypto::hex(&random)))
}

fn sync_dir(dir: &Path) {
    if let Ok(file) = File::open(dir) {
        let _ = file.sync_all();
    }
}

/// Write `contents` to `path` via tmp-file + rename + fsync, so a
/// crash never leaves a torn metadata file.
fn write_atomic(path: &Path, contents: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut file = File::create(&tmp)?;
        file.write_all(contents)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        sync_dir(dir);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

pub struct BlobStore {
    root: PathBuf,
    uploads_dir: PathBuf,
    max_blob_bytes: u64,
    upload_ttl_secs: u64,
    lock: Mutex<()>,
}

impl BlobStore {
    /// Open (creating if needed) `<data_dir>/blobs/`, sweep expired
    /// incomplete uploads and orphan files left by a crash between
    /// commit steps. Invalid `VAZI_MAX_BLOB_BYTES` /
    /// `VAZI_BLOB_UPLOAD_TTL_SECS` values fail loudly.
    pub fn open(data_dir: &Path) -> Result<BlobStore> {
        let max_blob_bytes = match std::env::var("VAZI_MAX_BLOB_BYTES") {
            Ok(text) => {
                let value: u64 = text.trim().parse().map_err(|_| {
                    VaziError::invalid(format!(
                        "VAZI_MAX_BLOB_BYTES must be an integer, got {text:?}"
                    ))
                })?;
                if value == 0 || value > HARD_MAX_BLOB_BYTES {
                    return Err(VaziError::invalid(format!(
                        "VAZI_MAX_BLOB_BYTES must be 1..={HARD_MAX_BLOB_BYTES}, got {value}"
                    )));
                }
                value
            }
            Err(_) => DEFAULT_MAX_BLOB_BYTES,
        };
        let upload_ttl_secs = match std::env::var("VAZI_BLOB_UPLOAD_TTL_SECS") {
            Ok(text) => text.trim().parse().map_err(|_| {
                VaziError::invalid(format!(
                    "VAZI_BLOB_UPLOAD_TTL_SECS must be an integer, got {text:?}"
                ))
            })?,
            Err(_) => DEFAULT_UPLOAD_TTL_SECS,
        };
        Self::open_with_limits(data_dir, max_blob_bytes, upload_ttl_secs)
    }

    pub fn open_with_limits(
        data_dir: &Path,
        max_blob_bytes: u64,
        upload_ttl_secs: u64,
    ) -> Result<BlobStore> {
        let root = data_dir.join("blobs");
        let uploads_dir = root.join("uploads");
        std::fs::create_dir_all(&uploads_dir)?;
        let store = BlobStore {
            root,
            uploads_dir,
            max_blob_bytes,
            upload_ttl_secs,
            lock: Mutex::new(()),
        };
        store.sweep_on_open();
        Ok(store)
    }

    pub fn max_blob_bytes(&self) -> u64 {
        self.max_blob_bytes
    }

    fn blob_data_path(&self, id: &str) -> PathBuf {
        self.root.join(format!("{id}.blob"))
    }
    fn blob_meta_path(&self, id: &str) -> PathBuf {
        self.root.join(format!("{id}.meta.json"))
    }
    fn upload_data_path(&self, upload_id: &str) -> PathBuf {
        self.uploads_dir.join(format!("{upload_id}.part"))
    }
    fn upload_meta_path(&self, upload_id: &str) -> PathBuf {
        self.uploads_dir.join(format!("{upload_id}.meta.json"))
    }

    /// Remove expired uploads, `.tmp` leftovers, and committed-blob
    /// halves (data without metadata or vice versa) from a crash
    /// mid-commit. Runs once at open, before serving.
    fn sweep_on_open(&self) {
        let _ = self.sweep_expired_uploads();
        for dir in [&self.root, &self.uploads_dir] {
            if let Ok(entries) = std::fs::read_dir(dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().map(|e| e == "tmp").unwrap_or(false) {
                        let _ = std::fs::remove_file(&path);
                    }
                }
            }
        }
        if let Ok(entries) = std::fs::read_dir(&self.root) {
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().into_owned();
                if let Some(id) = name.strip_suffix(".blob") {
                    if valid_id(id, "blob_") && !self.blob_meta_path(id).exists() {
                        let _ = std::fs::remove_file(&path);
                    }
                } else if let Some(id) = name.strip_suffix(".meta.json") {
                    if valid_id(id, "blob_") && !self.blob_data_path(id).exists() {
                        let _ = std::fs::remove_file(&path);
                    }
                }
            }
        }
    }

    /// Delete incomplete uploads past their TTL. Returns how many
    /// were removed. Called at open and on each upload begin, so
    /// abandoned uploads do not accumulate while the server runs.
    pub fn sweep_expired_uploads(&self) -> usize {
        let now = crate::tokens::now_micros();
        let mut removed = 0;
        if let Ok(entries) = std::fs::read_dir(&self.uploads_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                let Some(upload_id) = name.strip_suffix(".meta.json") else {
                    continue;
                };
                if !valid_id(upload_id, "upl_") {
                    continue;
                }
                let expired = self
                    .load_upload(upload_id)
                    .map(|meta| meta.expires_at_micros <= now)
                    .unwrap_or(true); // unreadable metadata: reclaim
                if expired {
                    self.remove_upload_files(upload_id);
                    removed += 1;
                }
            }
        }
        removed
    }

    fn remove_upload_files(&self, upload_id: &str) {
        let _ = std::fs::remove_file(self.upload_data_path(upload_id));
        let _ = std::fs::remove_file(self.upload_meta_path(upload_id));
    }

    fn load_upload(&self, upload_id: &str) -> Result<UploadMeta> {
        if !valid_id(upload_id, "upl_") {
            return Err(not_found("blob upload", upload_id));
        }
        let text = std::fs::read_to_string(self.upload_meta_path(upload_id))
            .map_err(|_| not_found("blob upload", upload_id))?;
        UploadMeta::from_json(&crate::json::parse(&text)?)
    }

    fn save_upload(&self, meta: &UploadMeta) -> Result<()> {
        write_atomic(
            &self.upload_meta_path(&meta.upload_id),
            meta.to_disk_json().to_string_compact().as_bytes(),
        )
    }

    fn load_blob(&self, id: &str) -> Result<BlobMeta> {
        if !valid_id(id, "blob_") {
            return Err(not_found("blob", id));
        }
        let text =
            std::fs::read_to_string(self.blob_meta_path(id)).map_err(|_| not_found("blob", id))?;
        BlobMeta::from_json(&crate::json::parse(&text)?)
    }

    fn check_upload_owner(meta: &UploadMeta, owner: &str, is_admin: bool) -> Result<()> {
        if !is_admin && meta.owner != owner {
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                "blob upload belongs to a different identity",
            ));
        }
        Ok(())
    }

    /// Load an upload, enforcing ownership and expiry (an expired
    /// upload is deleted and reported as not found).
    fn live_upload(&self, upload_id: &str, owner: &str, is_admin: bool) -> Result<UploadMeta> {
        let meta = self.load_upload(upload_id)?;
        Self::check_upload_owner(&meta, owner, is_admin)?;
        if meta.expires_at_micros <= crate::tokens::now_micros() {
            self.remove_upload_files(upload_id);
            return Err(VaziError::new(
                ErrorCode::RecordNotFound,
                format!("blob upload {upload_id} expired and was cleaned up"),
            ));
        }
        Ok(meta)
    }

    pub fn begin_upload(
        &self,
        owner: &str,
        name: Option<String>,
        content_type: Option<String>,
        chunk_size: Option<usize>,
        expected_size: Option<u64>,
        expected_crc32: Option<u32>,
    ) -> Result<UploadMeta> {
        let chunk_size = chunk_size.unwrap_or(DEFAULT_CHUNK_SIZE);
        if !(MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE).contains(&chunk_size) {
            return Err(VaziError::invalid(format!(
                "chunk_size must be {MIN_CHUNK_SIZE}..={MAX_CHUNK_SIZE} bytes, got {chunk_size}"
            )));
        }
        // content_type is echoed back in a Content-Type response
        // header on range downloads: accept only a plain
        // token/token media type (no CRLF/header injection).
        if let Some(content_type) = &content_type {
            let valid = content_type.len() <= 255
                && content_type
                    .split_once('/')
                    .map(|(a, b)| {
                        !a.is_empty()
                            && !b.is_empty()
                            && content_type.bytes().all(|c| {
                                c.is_ascii_alphanumeric()
                                    || matches!(
                                        c,
                                        b'/' | b'-' | b'.' | b'+' | b'_' | b';' | b'=' | b' '
                                    )
                            })
                    })
                    .unwrap_or(false);
            if !valid {
                return Err(VaziError::invalid(format!(
                    "content_type must be a plain media type like video/mp4, got {content_type:?}"
                )));
            }
        }
        if let Some(name) = &name {
            if name.len() > 1024 {
                return Err(VaziError::invalid("blob name exceeds 1024 bytes"));
            }
        }
        if let Some(size) = expected_size {
            if size > self.max_blob_bytes {
                return Err(VaziError::new(
                    ErrorCode::PayloadTooLarge,
                    format!(
                        "expected_size {size} exceeds max blob size {} bytes",
                        self.max_blob_bytes
                    ),
                ));
            }
        }
        let _guard = self.lock.lock().unwrap();
        self.sweep_expired_uploads();
        let now = crate::tokens::now_micros();
        let meta = UploadMeta {
            upload_id: new_id("upl_")?,
            blob_id: new_id("blob_")?,
            owner: owner.to_string(),
            name,
            content_type,
            chunk_size,
            expected_size,
            expected_crc32,
            received_bytes: 0,
            next_chunk: 0,
            last_chunk_len: 0,
            chunk_crc32: Vec::new(),
            created_at_micros: now,
            expires_at_micros: now + (self.upload_ttl_secs as i64) * 1_000_000,
        };
        File::create(self.upload_data_path(&meta.upload_id))?;
        self.save_upload(&meta)?;
        Ok(meta)
    }

    pub fn upload_status(
        &self,
        upload_id: &str,
        owner: &str,
        is_admin: bool,
    ) -> Result<UploadMeta> {
        let _guard = self.lock.lock().unwrap();
        self.live_upload(upload_id, owner, is_admin)
    }

    /// Append one sequential chunk. `bytes.len()` must be
    /// `1..=chunk_size`; a short chunk marks the end of the stream
    /// (only commit/abort may follow). Retrying the most recent
    /// chunk with identical bytes succeeds without appending again.
    pub fn put_chunk(
        &self,
        upload_id: &str,
        owner: &str,
        is_admin: bool,
        index: u64,
        bytes: &[u8],
        expected_chunk_crc32: Option<u32>,
    ) -> Result<(UploadMeta, u32, bool)> {
        let _guard = self.lock.lock().unwrap();
        let mut meta = self.live_upload(upload_id, owner, is_admin)?;
        if bytes.is_empty() {
            return Err(VaziError::invalid(
                "chunk body is empty; commit the upload instead of sending an empty chunk",
            ));
        }
        if bytes.len() > meta.chunk_size {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "chunk of {} bytes exceeds negotiated chunk_size {}",
                    bytes.len(),
                    meta.chunk_size
                ),
            ));
        }
        let chunk_crc = crc32(bytes);
        if let Some(expected) = expected_chunk_crc32 {
            if expected != chunk_crc {
                return Err(VaziError::invalid(format!(
                    "chunk crc32 mismatch: header {} but body hashes to {}",
                    crc_hex(expected),
                    crc_hex(chunk_crc)
                )));
            }
        }
        // Idempotent retry of the last chunk (response was lost).
        // checked_add: index == u64::MAX must not overflow.
        if index.checked_add(1) == Some(meta.next_chunk)
            && meta.last_chunk_len == bytes.len() as u64
            && meta.chunk_crc32.last() == Some(&chunk_crc)
        {
            return Ok((meta, chunk_crc, true));
        }
        if index != meta.next_chunk {
            return Err(VaziError::invalid(format!(
                "chunks must arrive sequentially: expected chunk {}, got {index}",
                meta.next_chunk
            )));
        }
        if meta.next_chunk > 0 && meta.last_chunk_len < meta.chunk_size as u64 {
            return Err(VaziError::invalid(
                "a short final chunk was already received; commit or abort this upload",
            ));
        }
        let new_total = meta
            .received_bytes
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| VaziError::new(ErrorCode::PayloadTooLarge, "blob size overflow"))?;
        if new_total > self.max_blob_bytes {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "blob would exceed max blob size {} bytes",
                    self.max_blob_bytes
                ),
            ));
        }
        if let Some(expected) = meta.expected_size {
            if new_total > expected {
                return Err(VaziError::invalid(format!(
                    "received bytes would exceed expected_size {expected}"
                )));
            }
        }
        // Data first (append + fsync), metadata second: metadata must
        // never claim bytes that a crash could take away.
        {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(self.upload_data_path(upload_id))?;
            file.write_all(bytes)?;
            file.sync_data()?;
        }
        meta.received_bytes = new_total;
        meta.next_chunk = meta.next_chunk.checked_add(1).ok_or_else(|| {
            VaziError::new(ErrorCode::PayloadTooLarge, "blob chunk count overflow")
        })?;
        meta.last_chunk_len = bytes.len() as u64;
        meta.chunk_crc32.push(chunk_crc);
        self.save_upload(&meta)?;
        Ok((meta, chunk_crc, false))
    }

    /// Verify (streaming re-read: size + whole-blob CRC-32) and
    /// publish the blob. On a verification failure the upload stays
    /// alive so the client can inspect/abort it.
    pub fn commit_upload(
        &self,
        upload_id: &str,
        owner: &str,
        is_admin: bool,
        expected_crc32: Option<u32>,
    ) -> Result<BlobMeta> {
        self.commit_upload_at(upload_id, owner, is_admin, expected_crc32, None)
    }

    /// Like [`BlobStore::commit_upload`], stamping `commit_lsn`
    /// (the engine LSN current at commit) into the blob metadata
    /// for PITR filtering. The stamp is the LSN *before* any row
    /// referencing the blob is inserted (blob first, row second),
    /// so `commit_lsn <= target` never excludes a blob whose
    /// referencing row is inside the target; it may keep an orphan
    /// whose row lands after the target, which is harmless.
    pub fn commit_upload_at(
        &self,
        upload_id: &str,
        owner: &str,
        is_admin: bool,
        expected_crc32: Option<u32>,
        commit_lsn: Option<u64>,
    ) -> Result<BlobMeta> {
        let _guard = self.lock.lock().unwrap();
        let meta = self.live_upload(upload_id, owner, is_admin)?;
        if let Some(expected) = meta.expected_size {
            if meta.received_bytes != expected {
                return Err(VaziError::invalid(format!(
                    "cannot commit: received {} bytes but expected_size is {expected}",
                    meta.received_bytes
                )));
            }
        }
        let expected_crc = match (meta.expected_crc32, expected_crc32) {
            (Some(a), Some(b)) if a != b => {
                return Err(VaziError::invalid(
                    "expected_crc32 at commit disagrees with the value given at upload begin",
                ))
            }
            (Some(a), _) => Some(a),
            (None, b) => b,
        };
        // Streaming verification: 64 KiB pieces, never whole-blob.
        let (size, whole_crc) = {
            let mut file = File::open(self.upload_data_path(upload_id))?;
            let mut state = 0xFFFF_FFFFu32;
            let mut total = 0u64;
            let mut buf = vec![0u8; IO_PIECE];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                state = crc32_update(state, &buf[..n]);
                total += n as u64;
            }
            (total, state ^ 0xFFFF_FFFF)
        };
        if size != meta.received_bytes {
            return Err(corrupt(format!(
                "upload data file holds {size} bytes but metadata records {}",
                meta.received_bytes
            )));
        }
        if let Some(expected) = expected_crc {
            if expected != whole_crc {
                return Err(VaziError::invalid(format!(
                    "whole-blob crc32 mismatch: expected {} but received data hashes to {}",
                    crc_hex(expected),
                    crc_hex(whole_crc)
                )));
            }
        }
        let blob = BlobMeta {
            id: meta.blob_id.clone(),
            owner: meta.owner.clone(),
            name: meta.name.clone(),
            content_type: meta.content_type.clone(),
            size,
            chunk_size: meta.chunk_size,
            chunk_count: meta.next_chunk,
            crc32: whole_crc,
            chunk_crc32: meta.chunk_crc32.clone(),
            created_at_micros: crate::tokens::now_micros(),
            commit_lsn,
        };
        std::fs::rename(
            self.upload_data_path(upload_id),
            self.blob_data_path(&blob.id),
        )?;
        sync_dir(&self.root);
        write_atomic(
            &self.blob_meta_path(&blob.id),
            blob.to_json().to_string_compact().as_bytes(),
        )?;
        let _ = std::fs::remove_file(self.upload_meta_path(upload_id));
        Ok(blob)
    }

    pub fn abort_upload(&self, upload_id: &str, owner: &str, is_admin: bool) -> Result<()> {
        let _guard = self.lock.lock().unwrap();
        let _meta = self.live_upload(upload_id, owner, is_admin)?;
        self.remove_upload_files(upload_id);
        Ok(())
    }

    pub fn blob_meta(&self, id: &str) -> Result<BlobMeta> {
        let _guard = self.lock.lock().unwrap();
        self.load_blob(id)
    }

    pub fn list_blobs(&self, limit: usize) -> Result<Vec<BlobMeta>> {
        let _guard = self.lock.lock().unwrap();
        let mut metas = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.root) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if let Some(id) = name.strip_suffix(".meta.json") {
                    if valid_id(id, "blob_") {
                        if let Ok(meta) = self.load_blob(id) {
                            metas.push(meta);
                        }
                    }
                }
            }
        }
        metas.sort_by_key(|m| m.created_at_micros);
        metas.truncate(limit.min(MAX_LIST));
        Ok(metas)
    }

    /// Read one chunk (at most `chunk_size` <= [`MAX_CHUNK_SIZE`]
    /// bytes) and verify its stored CRC-32 before returning it.
    pub fn read_chunk(&self, id: &str, index: u64) -> Result<(BlobMeta, Vec<u8>, u32)> {
        let _guard = self.lock.lock().unwrap();
        let meta = self.load_blob(id)?;
        if index >= meta.chunk_count {
            return Err(not_found("blob chunk", &format!("{id}/{index}")));
        }
        let offset = index * meta.chunk_size as u64;
        let len = (meta.size - offset).min(meta.chunk_size as u64) as usize;
        let mut buf = vec![0u8; len];
        let mut file = File::open(self.blob_data_path(id))?;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buf)?;
        let crc = crc32(&buf);
        let stored = meta.chunk_crc32.get(index as usize).copied().unwrap_or(0);
        if crc != stored {
            return Err(corrupt(format!(
                "blob {id} chunk {index} crc32 mismatch: stored {} but data hashes to {}",
                crc_hex(stored),
                crc_hex(crc)
            )));
        }
        Ok((meta, buf, crc))
    }

    /// Read an inclusive byte range. The caller bounds the span to
    /// [`MAX_CHUNK_SIZE`]; this reads exactly the span, nothing more.
    /// (Per-chunk CRC verification is on the chunk endpoint; range
    /// readers verify against the whole-blob CRC in metadata.)
    pub fn read_range(
        &self,
        id: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<(BlobMeta, Vec<u8>)> {
        let _guard = self.lock.lock().unwrap();
        let meta = self.load_blob(id)?;
        if start > end_inclusive || end_inclusive >= meta.size {
            return Err(VaziError::invalid(format!(
                "range {start}-{end_inclusive} is outside blob of {} bytes",
                meta.size
            )));
        }
        let len = (end_inclusive - start + 1) as usize;
        let mut buf = vec![0u8; len];
        let mut file = File::open(self.blob_data_path(id))?;
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut buf)?;
        Ok((meta, buf))
    }

    pub fn delete_blob(&self, id: &str, owner: &str, is_admin: bool) -> Result<BlobMeta> {
        let _guard = self.lock.lock().unwrap();
        let meta = self.load_blob(id)?;
        if !is_admin && meta.owner != owner {
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                "only the blob owner or an admin may delete this blob",
            ));
        }
        let _ = std::fs::remove_file(self.blob_data_path(id));
        let _ = std::fs::remove_file(self.blob_meta_path(id));
        sync_dir(&self.root);
        Ok(meta)
    }

    /// Copy every committed blob pair into `dest_blobs_dir` (the
    /// `blobs/` directory of a backup) under the store lock, so a
    /// concurrent commit/delete cannot tear a pair mid-copy —
    /// blob operations block for the duration, the same stated
    /// trade-off as the hot-backup engine lock. Incomplete uploads
    /// (`uploads/`) are never copied. Each copied pair is CRC-
    /// verified against its metadata before returning.
    pub fn snapshot_committed(&self, dest_blobs_dir: &Path) -> Result<BlobBackupSummary> {
        let _guard = self.lock.lock().unwrap();
        copy_committed_pairs(&self.root, dest_blobs_dir)
    }
}

// ---------------------------------------------------------------------------
// Backup pair copy / verification (shared by hot backup and the CLI)
// ---------------------------------------------------------------------------

/// Result of copying committed blob pairs into a backup.
#[derive(Debug, Clone, Default)]
pub struct BlobBackupSummary {
    /// Number of committed blob pairs copied.
    pub count: usize,
    /// Total bytes of blob data (`*.blob` files; metadata excluded).
    pub bytes: u64,
    /// Backup-relative paths (`blobs/<id>.blob`, `blobs/<id>.meta.json`),
    /// sorted — these go into the manifest `files=` list so they are
    /// covered by SHA256SUMS and backup encryption.
    pub files: Vec<String>,
    /// Incomplete pairs in the source (data without metadata or
    /// vice versa — a crash mid-commit, or an offline copy racing
    /// a live server) that were excluded, never silently included.
    pub skipped_incomplete: usize,
}

/// Scan a blobs directory: complete pairs' metadata (sorted by id)
/// and the ids of incomplete pairs. A missing directory is empty.
/// Files that are not blob pairs (`uploads/`, `.tmp` leftovers) are
/// ignored; a `*.blob`/`*.meta.json` with a malformed id is
/// corruption and fails.
fn scan_blob_pairs(blobs_dir: &Path) -> Result<(Vec<BlobMeta>, Vec<String>)> {
    let mut data_ids = std::collections::BTreeSet::new();
    let mut meta_ids = std::collections::BTreeSet::new();
    let entries = match std::fs::read_dir(blobs_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), Vec::new())),
        Err(e) => return Err(e.into()),
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(id) = name.strip_suffix(".blob") {
            if !valid_id(id, "blob_") {
                return Err(corrupt(format!(
                    "malformed blob file name {name} in {}",
                    blobs_dir.display()
                )));
            }
            data_ids.insert(id.to_string());
        } else if let Some(id) = name.strip_suffix(".meta.json") {
            if !valid_id(id, "blob_") {
                return Err(corrupt(format!(
                    "malformed blob metadata file name {name} in {}",
                    blobs_dir.display()
                )));
            }
            meta_ids.insert(id.to_string());
        }
    }
    let mut metas = Vec::new();
    let mut incomplete = Vec::new();
    for id in data_ids.union(&meta_ids) {
        if data_ids.contains(id) && meta_ids.contains(id) {
            let text = std::fs::read_to_string(blobs_dir.join(format!("{id}.meta.json")))?;
            let meta = BlobMeta::from_json(&crate::json::parse(&text)?)?;
            if meta.id != *id {
                return Err(corrupt(format!(
                    "blob metadata {id}.meta.json describes a different blob {}",
                    meta.id
                )));
            }
            metas.push(meta);
        } else {
            incomplete.push(id.clone());
        }
    }
    Ok((metas, incomplete))
}

/// Verify every committed pair in `blobs_dir`: pair completeness,
/// metadata parses and matches the file name, data size equals
/// `meta.size`, and the streaming whole-blob CRC-32 equals
/// `meta.crc32`. An incomplete pair here is corruption (a backup
/// must never contain half a blob), unlike in a live source
/// directory. Returns the verified metadata sorted by id; a
/// missing directory verifies as zero blobs (the caller compares
/// against the manifest count).
pub fn verify_blob_pairs(blobs_dir: &Path) -> Result<Vec<BlobMeta>> {
    let (metas, incomplete) = scan_blob_pairs(blobs_dir)?;
    if let Some(id) = incomplete.first() {
        return Err(corrupt(format!(
            "incomplete blob pair for {id} in {} ({} half-pair(s)); the backup is corrupt or truncated",
            blobs_dir.display(),
            incomplete.len()
        )));
    }
    for meta in &metas {
        if meta.chunk_crc32.len() as u64 != meta.chunk_count {
            return Err(corrupt(format!(
                "blob {} metadata lists {} chunk CRCs for {} chunks",
                meta.id,
                meta.chunk_crc32.len(),
                meta.chunk_count
            )));
        }
        let mut file = File::open(blobs_dir.join(format!("{}.blob", meta.id)))?;
        let mut state = 0xFFFF_FFFFu32;
        let mut total = 0u64;
        let mut buf = vec![0u8; IO_PIECE];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            state = crc32_update(state, &buf[..n]);
            total += n as u64;
        }
        let crc = state ^ 0xFFFF_FFFF;
        if total != meta.size {
            return Err(corrupt(format!(
                "blob {} holds {total} bytes but metadata records {}",
                meta.id, meta.size
            )));
        }
        if crc != meta.crc32 {
            return Err(corrupt(format!(
                "blob {} crc32 mismatch: metadata {} but data hashes to {}",
                meta.id,
                crc_hex(meta.crc32),
                crc_hex(crc)
            )));
        }
    }
    Ok(metas)
}

/// Copy committed pairs from a live/source blobs directory into
/// `dest_blobs_dir`, excluding incomplete pairs (counted in the
/// summary) and `uploads/`. The copies are CRC-verified before
/// returning, so a source blob that is already corrupt fails the
/// backup loudly instead of being archived. No destination
/// directory is created when there is nothing to copy.
pub fn copy_committed_pairs(
    src_blobs_dir: &Path,
    dest_blobs_dir: &Path,
) -> Result<BlobBackupSummary> {
    let (metas, incomplete) = scan_blob_pairs(src_blobs_dir)?;
    let mut summary = BlobBackupSummary {
        skipped_incomplete: incomplete.len(),
        ..Default::default()
    };
    if metas.is_empty() {
        return Ok(summary);
    }
    std::fs::create_dir_all(dest_blobs_dir)?;
    for meta in &metas {
        for suffix in ["blob", "meta.json"] {
            let name = format!("{}.{suffix}", meta.id);
            std::fs::copy(src_blobs_dir.join(&name), dest_blobs_dir.join(&name))?;
            summary.files.push(format!("blobs/{name}"));
        }
        summary.count += 1;
        summary.bytes += meta.size;
    }
    summary.files.sort();
    // Verify what actually landed (catches corrupt source + torn copy).
    let verified = verify_blob_pairs(dest_blobs_dir)?;
    if verified.len() != summary.count {
        return Err(corrupt(format!(
            "blob copy verification found {} pairs, expected {}",
            verified.len(),
            summary.count
        )));
    }
    Ok(summary)
}

// ---------------------------------------------------------------------------
// HTTP endpoints (dispatched from http::handle_http_connection)
// ---------------------------------------------------------------------------

pub(crate) struct BlobHttpResponse {
    pub status: u16,
    pub content_type: String,
    pub body: Vec<u8>,
    pub extra_headers: String,
}

fn json_response(status: u16, body: Json) -> BlobHttpResponse {
    BlobHttpResponse {
        status,
        content_type: "application/json; charset=utf-8".to_string(),
        body: body.to_string_compact().into_bytes(),
        extra_headers: String::new(),
    }
}

fn require_write_role(shared: &Shared, identity: &Identity) -> std::result::Result<(), HttpError> {
    if identity.role == Role::ReadOnly {
        shared.audit(
            "permission",
            &identity.name,
            "blob_write_denied",
            "failure",
            &format!("role={}", identity.role.as_str()),
        );
        return Err(VaziError::new(
            ErrorCode::PermissionDenied,
            "blob upload/delete requires the readwrite or admin role",
        )
        .into());
    }
    Ok(())
}

fn opt_string(body: &Json, key: &str) -> Result<Option<String>> {
    match body.get(key) {
        None | Some(Json::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .map(|s| Some(s.to_string()))
            .ok_or_else(|| VaziError::invalid(format!("body.{key} must be a string"))),
    }
}

fn opt_crc(body: &Json, key: &str) -> Result<Option<u32>> {
    match opt_string(body, key)? {
        None => Ok(None),
        Some(text) => Ok(Some(parse_crc_hex(&text)?)),
    }
}

/// Parse a single-range `Range: bytes=...` header against `size`.
/// Returns the inclusive (start, end) span, bounded to
/// [`MAX_CHUNK_SIZE`] bytes; anything else is a 416.
fn parse_range(header: &str, size: u64) -> std::result::Result<(u64, u64), HttpError> {
    let unsatisfiable = |message: String| -> HttpError {
        let mut e = err(416, ErrorCode::InvalidValue.as_u32(), message);
        e.extra_headers = format!("Content-Range: bytes */{size}\r\n");
        e
    };
    let spec = header
        .trim()
        .strip_prefix("bytes=")
        .ok_or_else(|| unsatisfiable("only single byte ranges are supported".into()))?;
    if spec.contains(',') {
        return Err(unsatisfiable(
            "multiple ranges are not supported; request one bounded range per call".into(),
        ));
    }
    let (start_text, end_text) = spec
        .split_once('-')
        .ok_or_else(|| unsatisfiable(format!("malformed Range header: {header:?}")))?;
    if size == 0 {
        return Err(unsatisfiable("blob is empty".into()));
    }
    let (start, end) = if start_text.trim().is_empty() {
        // Suffix range: last N bytes.
        let n: u64 = end_text
            .trim()
            .parse()
            .map_err(|_| unsatisfiable(format!("malformed Range header: {header:?}")))?;
        if n == 0 {
            return Err(unsatisfiable("suffix range length must be positive".into()));
        }
        (size.saturating_sub(n), size - 1)
    } else {
        let start: u64 = start_text
            .trim()
            .parse()
            .map_err(|_| unsatisfiable(format!("malformed Range header: {header:?}")))?;
        let end: u64 = if end_text.trim().is_empty() {
            size - 1
        } else {
            end_text
                .trim()
                .parse()
                .map_err(|_| unsatisfiable(format!("malformed Range header: {header:?}")))?
        };
        (start, end.min(size - 1))
    };
    if start >= size || start > end {
        return Err(unsatisfiable(format!(
            "range {start}-{end} is outside blob of {size} bytes"
        )));
    }
    if end - start + 1 > MAX_CHUNK_SIZE as u64 {
        return Err(unsatisfiable(format!(
            "range span exceeds the per-request bound of {MAX_CHUNK_SIZE} bytes; \
             page through the blob with smaller ranges or the chunk endpoint"
        )));
    }
    Ok((start, end))
}

pub(crate) fn is_blob_path(path: &str) -> bool {
    path == "/v1/blobs" || path.starts_with("/v1/blobs/")
}

/// Body-size cap the HTTP layer applies *before* reading a blob
/// request body, so a chunk upload can never make the server buffer
/// more than [`MAX_CHUNK_SIZE`] bytes (control bodies far less),
/// regardless of the general `max_request_bytes` setting.
pub(crate) fn body_cap(method: &str, path: &str, max_request_bytes: usize) -> usize {
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    let is_chunk_put = method == "PUT"
        && matches!(
            segments.as_slice(),
            ["v1", "blobs", "uploads", _, "chunks", _]
        );
    if is_chunk_put {
        max_request_bytes.min(MAX_CHUNK_SIZE)
    } else {
        max_request_bytes.min(MAX_CONTROL_BODY_BYTES)
    }
}

pub(crate) fn handle(
    shared: &Shared,
    request: &Request,
    peer_ip: &str,
) -> std::result::Result<BlobHttpResponse, HttpError> {
    // Same auth + rate-limit pipeline as the JSON routes.
    shared.rate_check(&format!("ip:{peer_ip}"))?;
    let identity = request.authenticate(shared, peer_ip)?;
    shared.rate_check(&identity.rate_key())?;
    if shared.db().engine().is_encrypted() {
        return Err(err(
            501,
            ErrorCode::NotImplemented.as_u32(),
            "streaming blobs are stored as plaintext files and are refused while \
             encryption at rest is enabled for the database (see docs/MEDIA_STORAGE.md)",
        ));
    }
    let is_admin = identity.role == Role::Admin;
    let segments: Vec<&str> = request.path.trim_matches('/').split('/').collect();
    let method = request.method.as_str();
    match (method, segments.as_slice()) {
        ("POST", ["v1", "blobs", "uploads"]) => {
            require_write_role(shared, &identity)?;
            let body = request.json_body()?;
            let chunk_size = match body.get("chunk_size") {
                None | Some(Json::Null) => None,
                Some(v) => Some(v.as_u64().ok_or_else(|| {
                    VaziError::invalid("body.chunk_size must be a positive integer")
                })? as usize),
            };
            // A chunk must also fit the server's general request cap.
            let chunk_size = chunk_size.map(|n| n.min(shared.config.max_request_bytes));
            let expected_size = match body.get("expected_size") {
                None | Some(Json::Null) => None,
                Some(v) => Some(v.as_u64().ok_or_else(|| {
                    VaziError::invalid("body.expected_size must be a non-negative integer")
                })?),
            };
            let meta = shared.blobs.begin_upload(
                &identity.rate_key(),
                opt_string(&body, "name")?,
                opt_string(&body, "content_type")?,
                chunk_size,
                expected_size,
                opt_crc(&body, "expected_crc32")?,
            )?;
            Ok(json_response(
                201,
                meta.to_json(shared.blobs.max_blob_bytes()),
            ))
        }
        ("GET", ["v1", "blobs", "uploads", upload_id]) => {
            let meta = shared
                .blobs
                .upload_status(upload_id, &identity.rate_key(), is_admin)?;
            Ok(json_response(
                200,
                meta.to_json(shared.blobs.max_blob_bytes()),
            ))
        }
        ("PUT", ["v1", "blobs", "uploads", upload_id, "chunks", index]) => {
            require_write_role(shared, &identity)?;
            let index: u64 = index.parse().map_err(|_| {
                VaziError::invalid(format!(
                    "chunk index must be a non-negative integer: {index}"
                ))
            })?;
            let expected_crc = match request.header("x-vazi-chunk-crc32") {
                Some(text) => Some(parse_crc_hex(text)?),
                None => None,
            };
            let (meta, chunk_crc, duplicate) = shared.blobs.put_chunk(
                upload_id,
                &identity.rate_key(),
                is_admin,
                index,
                &request.body,
                expected_crc,
            )?;
            Ok(json_response(
                200,
                Json::obj(vec![
                    ("upload_id", Json::str(meta.upload_id.clone())),
                    ("chunk_index", Json::u64(index)),
                    ("chunk_crc32", Json::str(crc_hex(chunk_crc))),
                    ("duplicate", Json::Bool(duplicate)),
                    ("next_chunk", Json::u64(meta.next_chunk)),
                    ("received_bytes", Json::u64(meta.received_bytes)),
                ]),
            ))
        }
        ("POST", ["v1", "blobs", "uploads", upload_id, "commit"]) => {
            require_write_role(shared, &identity)?;
            let body = request.json_body()?;
            // Stamp the engine LSN current at commit so PITR
            // restore can exclude blobs newer than --target-lsn.
            let blob = shared.blobs.commit_upload_at(
                upload_id,
                &identity.rate_key(),
                is_admin,
                opt_crc(&body, "expected_crc32")?,
                Some(shared.db().engine().current_lsn()),
            )?;
            shared.audit(
                "admin",
                &identity.name,
                "blob_commit",
                "success",
                &format!(
                    "blob_id={} size={} crc32={}",
                    blob.id,
                    blob.size,
                    crc_hex(blob.crc32)
                ),
            );
            Ok(json_response(201, blob.to_json()))
        }
        ("DELETE", ["v1", "blobs", "uploads", upload_id]) => {
            require_write_role(shared, &identity)?;
            shared
                .blobs
                .abort_upload(upload_id, &identity.rate_key(), is_admin)?;
            shared.audit(
                "admin",
                &identity.name,
                "blob_upload_abort",
                "success",
                &format!("upload_id={upload_id}"),
            );
            Ok(json_response(
                200,
                Json::obj(vec![("aborted", Json::Bool(true))]),
            ))
        }
        ("GET", ["v1", "blobs"]) => {
            let limit: usize = request
                .query_param("limit")
                .and_then(|v| v.parse().ok())
                .unwrap_or(100)
                .min(MAX_LIST);
            let blobs = shared.blobs.list_blobs(limit)?;
            Ok(json_response(
                200,
                Json::obj(vec![(
                    "blobs",
                    Json::Array(blobs.iter().map(|b| b.to_json()).collect()),
                )]),
            ))
        }
        ("GET", ["v1", "blobs", id]) => {
            let meta = shared.blobs.blob_meta(id)?;
            match request.header("range") {
                None => Ok(json_response(200, meta.to_json())),
                Some(range) => {
                    let (start, end) = parse_range(range, meta.size)?;
                    let (meta, bytes) = shared.blobs.read_range(id, start, end)?;
                    Ok(BlobHttpResponse {
                        status: 206,
                        content_type: meta
                            .content_type
                            .clone()
                            .unwrap_or_else(|| "application/octet-stream".to_string()),
                        body: bytes,
                        extra_headers: format!(
                            "Content-Range: bytes {start}-{end}/{}\r\n\
                             Accept-Ranges: bytes\r\n\
                             X-Vazi-Blob-Crc32: {}\r\n\
                             X-Vazi-Blob-Size: {}\r\n",
                            meta.size,
                            crc_hex(meta.crc32),
                            meta.size
                        ),
                    })
                }
            }
        }
        ("GET", ["v1", "blobs", id, "chunks", index]) => {
            let index: u64 = index.parse().map_err(|_| {
                VaziError::invalid(format!(
                    "chunk index must be a non-negative integer: {index}"
                ))
            })?;
            let (meta, bytes, chunk_crc) = shared.blobs.read_chunk(id, index)?;
            let start = index * meta.chunk_size as u64;
            let end = start + bytes.len() as u64 - 1;
            Ok(BlobHttpResponse {
                status: 200,
                content_type: "application/octet-stream".to_string(),
                body: bytes,
                extra_headers: format!(
                    "Content-Range: bytes {start}-{end}/{}\r\n\
                     Accept-Ranges: bytes\r\n\
                     X-Vazi-Chunk-Index: {index}\r\n\
                     X-Vazi-Chunk-Count: {}\r\n\
                     X-Vazi-Chunk-Crc32: {}\r\n\
                     X-Vazi-Blob-Crc32: {}\r\n\
                     X-Vazi-Blob-Size: {}\r\n",
                    meta.size,
                    meta.chunk_count,
                    crc_hex(chunk_crc),
                    crc_hex(meta.crc32),
                    meta.size
                ),
            })
        }
        ("DELETE", ["v1", "blobs", id]) => {
            require_write_role(shared, &identity)?;
            let meta = shared
                .blobs
                .delete_blob(id, &identity.rate_key(), is_admin)?;
            shared.audit(
                "admin",
                &identity.name,
                "blob_delete",
                "success",
                &format!("blob_id={} size={}", meta.id, meta.size),
            );
            Ok(json_response(
                200,
                Json::obj(vec![
                    ("deleted", Json::Bool(true)),
                    ("id", Json::str(meta.id)),
                ]),
            ))
        }
        _ => {
            // Known blob path shape with a wrong method -> 405.
            let known = matches!(
                segments.as_slice(),
                ["v1", "blobs"]
                    | ["v1", "blobs", "uploads"]
                    | ["v1", "blobs", "uploads", _]
                    | ["v1", "blobs", "uploads", _, "chunks", _]
                    | ["v1", "blobs", "uploads", _, "commit"]
                    | ["v1", "blobs", _]
                    | ["v1", "blobs", _, "chunks", _]
            );
            if known {
                Err(err(
                    405,
                    ErrorCode::InvalidValue.as_u32(),
                    format!("method {method} not allowed on {}", request.path),
                ))
            } else {
                Err(err(
                    404,
                    ErrorCode::InvalidValue.as_u32(),
                    format!("no such route: {method} {}", request.path),
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_store(tag: &str, max_blob: u64, ttl_secs: u64) -> (PathBuf, BlobStore) {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("vazi-blob-unit-{}-{tag}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = BlobStore::open_with_limits(&dir, max_blob, ttl_secs).unwrap();
        (dir, store)
    }

    fn payload(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| ((i as u32).wrapping_mul(31) ^ seed as u32) as u8)
            .collect()
    }

    #[test]
    fn crc32_matches_core_vectors() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b"VAZI"), vazi_core::crc32(b"VAZI"));
    }

    #[test]
    fn upload_commit_download_chunks_and_range() {
        let (dir, store) = temp_store("roundtrip", 10 * 1024 * 1024, 3600);
        let chunk = MIN_CHUNK_SIZE;
        let data = payload(chunk * 2 + 123, 7);
        let up = store
            .begin_upload(
                "user:alice",
                Some("clip.mp4".into()),
                Some("video/mp4".into()),
                Some(chunk),
                Some(data.len() as u64),
                Some(crc32(&data)),
            )
            .unwrap();
        for (i, piece) in data.chunks(chunk).enumerate() {
            let (meta, crc, dup) = store
                .put_chunk(
                    &up.upload_id,
                    "user:alice",
                    false,
                    i as u64,
                    piece,
                    Some(crc32(piece)),
                )
                .unwrap();
            assert_eq!(crc, crc32(piece));
            assert!(!dup);
            assert_eq!(meta.next_chunk, i as u64 + 1);
            assert!(piece.len() <= chunk, "chunk bound");
        }
        // Idempotent retry of the last chunk does not append again.
        let last = &data[chunk * 2..];
        let (meta, _, dup) = store
            .put_chunk(&up.upload_id, "user:alice", false, 2, last, None)
            .unwrap();
        assert!(dup);
        assert_eq!(meta.received_bytes, data.len() as u64);

        let blob = store
            .commit_upload(&up.upload_id, "user:alice", false, None)
            .unwrap();
        assert_eq!(blob.id, up.blob_id);
        assert_eq!(blob.size, data.len() as u64);
        assert_eq!(blob.chunk_count, 3);
        assert_eq!(blob.crc32, crc32(&data));

        // Chunk iterator path: every piece bounded by chunk_size.
        let mut joined = Vec::new();
        for i in 0..blob.chunk_count {
            let (_, piece, crc) = store.read_chunk(&blob.id, i).unwrap();
            assert!(piece.len() <= chunk);
            assert_eq!(crc, crc32(&piece));
            joined.extend_from_slice(&piece);
        }
        assert_eq!(joined, data);

        // Range spanning a chunk boundary.
        let (_, slice) = store
            .read_range(&blob.id, (chunk - 5) as u64, (chunk + 5) as u64)
            .unwrap();
        assert_eq!(slice, data[chunk - 5..=chunk + 5]);

        // Upload files are gone after commit.
        assert!(!store.upload_data_path(&up.upload_id).exists());
        assert!(store.blob_data_path(&blob.id).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn empty_blob_commits_and_has_no_chunks() {
        let (dir, store) = temp_store("empty", 1024, 3600);
        let up = store
            .begin_upload("user:a", None, None, None, Some(0), Some(0))
            .unwrap();
        let blob = store
            .commit_upload(&up.upload_id, "user:a", false, None)
            .unwrap();
        assert_eq!(blob.size, 0);
        assert_eq!(blob.chunk_count, 0);
        assert_eq!(blob.crc32, 0);
        assert!(store.read_chunk(&blob.id, 0).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_out_of_order_oversize_bad_crc_and_short_chunk_continuation() {
        let (dir, store) = temp_store("reject", 10 * 1024 * 1024, 3600);
        let chunk = MIN_CHUNK_SIZE;
        let up = store
            .begin_upload("user:a", None, None, Some(chunk), None, None)
            .unwrap();
        // Out of order.
        assert!(store
            .put_chunk(&up.upload_id, "user:a", false, 1, &payload(chunk, 1), None)
            .is_err());
        // Oversize chunk.
        let err = store
            .put_chunk(
                &up.upload_id,
                "user:a",
                false,
                0,
                &payload(chunk + 1, 1),
                None,
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::PayloadTooLarge);
        // Bad declared CRC.
        assert!(store
            .put_chunk(
                &up.upload_id,
                "user:a",
                false,
                0,
                &payload(chunk, 1),
                Some(0xDEAD_BEEF)
            )
            .is_err());
        // Empty chunk.
        assert!(store
            .put_chunk(&up.upload_id, "user:a", false, 0, &[], None)
            .is_err());
        // u64::MAX chunk index: rejected, never an overflow panic.
        assert!(store
            .put_chunk(
                &up.upload_id,
                "user:a",
                false,
                u64::MAX,
                &payload(1, 3),
                None
            )
            .is_err());
        // Short chunk ends the stream.
        store
            .put_chunk(&up.upload_id, "user:a", false, 0, &payload(10, 1), None)
            .unwrap();
        assert!(store
            .put_chunk(&up.upload_id, "user:a", false, 1, &payload(chunk, 2), None)
            .is_err());
        // Wrong owner cannot drive or abort the upload; admin can.
        assert!(store.abort_upload(&up.upload_id, "user:b", false).is_err());
        store.abort_upload(&up.upload_id, "user:b", true).unwrap();
        assert!(!store.upload_data_path(&up.upload_id).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn size_limits_and_commit_verification() {
        let (dir, store) = temp_store("limits", MIN_CHUNK_SIZE as u64 * 2, 3600);
        // expected_size over the cap is refused at begin.
        let err = store
            .begin_upload(
                "user:a",
                None,
                None,
                None,
                Some(MIN_CHUNK_SIZE as u64 * 3),
                None,
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::PayloadTooLarge);
        // Chunk size outside the negotiable range is refused.
        assert!(store
            .begin_upload("user:a", None, None, Some(MAX_CHUNK_SIZE + 1), None, None)
            .is_err());
        assert!(store
            .begin_upload("user:a", None, None, Some(MIN_CHUNK_SIZE - 1), None, None)
            .is_err());

        let up = store
            .begin_upload("user:a", None, None, Some(MIN_CHUNK_SIZE), None, None)
            .unwrap();
        for i in 0..2 {
            store
                .put_chunk(
                    &up.upload_id,
                    "user:a",
                    false,
                    i,
                    &payload(MIN_CHUNK_SIZE, i as u8),
                    None,
                )
                .unwrap();
        }
        // Third chunk would exceed max blob size.
        let err = store
            .put_chunk(&up.upload_id, "user:a", false, 2, &payload(1, 9), None)
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::PayloadTooLarge);
        // Wrong whole-blob CRC at commit: refused, upload survives.
        assert!(store
            .commit_upload(&up.upload_id, "user:a", false, Some(0xDEAD_BEEF))
            .is_err());
        assert!(store.upload_status(&up.upload_id, "user:a", false).is_ok());
        store.abort_upload(&up.upload_id, "user:a", false).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn expired_uploads_are_swept_and_unusable() {
        let (dir, store) = temp_store("expiry", 1024 * 1024, 0);
        let up = store
            .begin_upload("user:a", None, None, None, None, None)
            .unwrap();
        // TTL 0: already expired; status cleans it up and 404s.
        assert!(store.upload_status(&up.upload_id, "user:a", false).is_err());
        assert!(!store.upload_data_path(&up.upload_id).exists());
        assert!(!store.upload_meta_path(&up.upload_id).exists());

        // Sweep on reopen removes expired uploads + crash orphans.
        let up2 = store
            .begin_upload("user:a", None, None, None, None, None)
            .unwrap();
        let orphan = store.blob_data_path("blob_00000000000000000000000000000000");
        std::fs::write(&orphan, b"orphan").unwrap();
        drop(store);
        let reopened = BlobStore::open_with_limits(&dir, 1024 * 1024, 0).unwrap();
        assert!(!reopened.upload_data_path(&up2.upload_id).exists());
        assert!(!orphan.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_requires_owner_or_admin_and_list_works() {
        let (dir, store) = temp_store("delete", 1024 * 1024, 3600);
        let up = store
            .begin_upload("user:alice", Some("a.bin".into()), None, None, None, None)
            .unwrap();
        store
            .put_chunk(&up.upload_id, "user:alice", false, 0, b"hello", None)
            .unwrap();
        let blob = store
            .commit_upload(&up.upload_id, "user:alice", false, None)
            .unwrap();
        assert_eq!(store.list_blobs(10).unwrap().len(), 1);
        let err = store.delete_blob(&blob.id, "user:bob", false).unwrap_err();
        assert_eq!(err.code, ErrorCode::PermissionDenied);
        store.delete_blob(&blob.id, "user:alice", false).unwrap();
        assert!(store.blob_meta(&blob.id).is_err());
        assert_eq!(store.list_blobs(10).unwrap().len(), 0);
        // Path-traversal-shaped ids never reach the filesystem.
        assert!(store.blob_meta("../../etc/passwd").is_err());
        assert!(store.blob_meta("blob_zzzz").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn content_type_header_injection_rejected() {
        let (dir, store) = temp_store("ctype", 1024 * 1024, 3600);
        for bad in [
            "video/mp4\r\nX-Injected: 1",
            "not-a-media-type",
            "video/",
            "/mp4",
            "video/mp4\n",
        ] {
            assert!(
                store
                    .begin_upload("user:a", None, Some(bad.into()), None, None, None)
                    .is_err(),
                "accepted bad content_type {bad:?}"
            );
        }
        assert!(store
            .begin_upload(
                "user:a",
                None,
                Some("video/mp4; codecs=avc1".into()),
                None,
                None,
                None
            )
            .is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn commit_lsn_stamped_and_old_meta_still_parses() {
        let (dir, store) = temp_store("commit-lsn", 10 * 1024 * 1024, 3600);
        let data = payload(1000, 3);
        let up = store
            .begin_upload("user:a", None, None, Some(MIN_CHUNK_SIZE), None, None)
            .unwrap();
        store
            .put_chunk(&up.upload_id, "user:a", false, 0, &data, None)
            .unwrap();
        let blob = store
            .commit_upload_at(&up.upload_id, "user:a", false, None, Some(4242))
            .unwrap();
        assert_eq!(blob.commit_lsn, Some(4242));
        // Persisted + reloaded, and exposed in JSON.
        assert_eq!(store.blob_meta(&blob.id).unwrap().commit_lsn, Some(4242));
        assert!(blob
            .to_json()
            .to_string_compact()
            .contains("\"commit_lsn\":4242"));
        // Metadata written before the field existed parses as None
        // and re-serializes without the field (old format preserved).
        let old = crate::json::parse(
            &blob
                .to_json()
                .to_string_compact()
                .replace(",\"commit_lsn\":4242", ""),
        )
        .unwrap();
        let parsed = BlobMeta::from_json(&old).unwrap();
        assert_eq!(parsed.commit_lsn, None);
        assert!(!parsed.to_json().to_string_compact().contains("commit_lsn"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_committed_excludes_uploads_and_incomplete_pairs() {
        let (dir, store) = temp_store("snapshot", 10 * 1024 * 1024, 3600);
        let data = payload(MIN_CHUNK_SIZE + 5, 9);
        let up = store
            .begin_upload("user:a", None, None, Some(MIN_CHUNK_SIZE), None, None)
            .unwrap();
        for (i, piece) in data.chunks(MIN_CHUNK_SIZE).enumerate() {
            store
                .put_chunk(&up.upload_id, "user:a", false, i as u64, piece, None)
                .unwrap();
        }
        let blob = store
            .commit_upload_at(&up.upload_id, "user:a", false, None, Some(7))
            .unwrap();
        // An incomplete upload and an orphan half-pair must not be copied.
        let pending = store
            .begin_upload("user:a", None, None, Some(MIN_CHUNK_SIZE), None, None)
            .unwrap();
        store
            .put_chunk(&pending.upload_id, "user:a", false, 0, b"partial", None)
            .unwrap();
        std::fs::write(
            dir.join("blobs")
                .join("blob_0123456789abcdef0123456789abcdef.blob"),
            b"orphan",
        )
        .unwrap();

        let dest = dir.join("backup").join("blobs");
        let summary = store.snapshot_committed(&dest).unwrap();
        assert_eq!(summary.count, 1);
        assert_eq!(summary.bytes, data.len() as u64);
        assert_eq!(summary.skipped_incomplete, 1);
        assert_eq!(
            summary.files,
            vec![
                format!("blobs/{}.blob", blob.id),
                format!("blobs/{}.meta.json", blob.id),
            ]
        );
        assert!(!dest.join("uploads").exists());
        let verified = verify_blob_pairs(&dest).unwrap();
        assert_eq!(verified.len(), 1);
        assert_eq!(verified[0].commit_lsn, Some(7));
        assert_eq!(
            std::fs::read(dest.join(format!("{}.blob", blob.id))).unwrap(),
            data
        );
        // Corruption and half-pairs in a backup are hard errors.
        let data_path = dest.join(format!("{}.blob", blob.id));
        let mut bytes = std::fs::read(&data_path).unwrap();
        bytes[0] ^= 0xFF;
        std::fs::write(&data_path, &bytes).unwrap();
        assert!(verify_blob_pairs(&dest).is_err(), "crc mismatch must fail");
        std::fs::write(&data_path, &data).unwrap();
        std::fs::remove_file(dest.join(format!("{}.meta.json", blob.id))).unwrap();
        assert!(verify_blob_pairs(&dest).is_err(), "half-pair must fail");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn range_parsing_bounds() {
        assert_eq!(parse_range("bytes=0-99", 1000).unwrap(), (0, 99));
        assert_eq!(parse_range("bytes=900-", 1000).unwrap(), (900, 999));
        assert_eq!(parse_range("bytes=-10", 1000).unwrap(), (990, 999));
        assert_eq!(parse_range("bytes=0-999999", 1000).unwrap(), (0, 999));
        assert!(parse_range("bytes=1000-", 1000).is_err());
        assert!(parse_range("bytes=0-1,5-6", 1000).is_err());
        // Span bound: > MAX_CHUNK_SIZE in one request is refused.
        let big = (MAX_CHUNK_SIZE as u64) * 2;
        assert!(parse_range(&format!("bytes=0-{}", big - 1), big).is_err());
        assert!(parse_range("bytes=0-", 0).is_err());
    }
}
