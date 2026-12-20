//! Streaming blob client (chunked upload/download) over the REST
//! API — see docs/MEDIA_STORAGE.md "Streaming blobs".
//!
//! Memory contract: neither upload nor download ever holds the whole
//! blob. Uploads buffer at most one negotiated chunk
//! ([`BlobWriter`], default 1 MiB, server hard cap 8 MiB); downloads
//! yield/fetch one chunk at a time ([`BlobChunks`] iterator,
//! [`BlobReader`] `Read`). Every chunk is CRC-32 verified in both
//! directions, and the whole-blob CRC-32 is verified at commit
//! (server-side re-read) and at the end of a download iteration.
//!
//! A committed blob is referenced by id; store the id in a row.
//! There is no transaction spanning blob commit + row insert:
//! upload first, then insert the row referencing the id.

use crate::rest::{parse_json, Json, RawResponse, RestClient};
use std::io::{Read, Write};
use vazi_core::{ErrorCode, Result, VaziError};

/// Default chunk size negotiated with the server (1 MiB/request).
pub const DEFAULT_BLOB_CHUNK_SIZE: usize = 1024 * 1024;
/// Server hard cap on one chunk request/response (8 MiB).
pub const MAX_BLOB_CHUNK_SIZE: usize = 8 * 1024 * 1024;
/// Server minimum negotiable chunk size (16 KiB).
pub const MIN_BLOB_CHUNK_SIZE: usize = 16 * 1024;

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

fn crc32_update(mut state: u32, data: &[u8]) -> u32 {
    for &b in data {
        state = CRC_TABLE[((state ^ b as u32) & 0xFF) as usize] ^ (state >> 8);
    }
    state
}

/// CRC-32 (IEEE) of `data` — the checksum used per chunk and for the
/// whole blob.
pub fn blob_crc32(data: &[u8]) -> u32 {
    crc32_update(0xFFFF_FFFF, data) ^ 0xFFFF_FFFF
}

fn crc_hex(crc: u32) -> String {
    format!("{crc:08x}")
}

fn parse_crc_hex(text: &str) -> Result<u32> {
    u32::from_str_radix(text.trim(), 16)
        .map_err(|_| VaziError::new(ErrorCode::ProtocolError, format!("bad crc32 hex: {text}")))
}

#[derive(Debug, Clone, Default)]
pub struct BlobUploadOptions {
    pub name: Option<String>,
    pub content_type: Option<String>,
    /// Bytes per chunk request; None = server default (1 MiB).
    /// Must be within MIN..=MAX_BLOB_CHUNK_SIZE.
    pub chunk_size: Option<usize>,
    /// Declared total size; the server rejects chunks beyond it and
    /// refuses commit until exactly this many bytes arrived.
    pub expected_size: Option<u64>,
}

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
    pub created_at_micros: i64,
}

impl BlobMeta {
    fn from_json(json: &Json) -> Result<BlobMeta> {
        let req_str = |key: &str| -> Result<String> {
            json.get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .ok_or_else(|| {
                    VaziError::new(ErrorCode::ProtocolError, format!("blob meta missing {key}"))
                })
        };
        let req_u64 = |key: &str| -> Result<u64> {
            json.get(key).and_then(|v| v.as_u64()).ok_or_else(|| {
                VaziError::new(ErrorCode::ProtocolError, format!("blob meta missing {key}"))
            })
        };
        Ok(BlobMeta {
            id: req_str("id")?,
            owner: req_str("owner").unwrap_or_default(),
            name: json
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            content_type: json
                .get("content_type")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            size: req_u64("size")?,
            chunk_size: req_u64("chunk_size")? as usize,
            chunk_count: req_u64("chunk_count")?,
            crc32: parse_crc_hex(&req_str("crc32")?)?,
            created_at_micros: json
                .get("created_at_micros")
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
        })
    }
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

/// Map a raw blob response to an error, honouring the server's
/// stable error code. Returns Ok(()) for 2xx.
fn check_status(status: u16, body: &[u8]) -> Result<()> {
    if status < 400 {
        return Ok(());
    }
    let text = String::from_utf8_lossy(body);
    if let Ok(json) = parse_json(&text) {
        if let Some(error) = json.get("error") {
            let code = error.get("code").and_then(|c| c.as_u64()).unwrap_or(9002) as u32;
            let message = error
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("HTTP error")
                .to_string();
            return Err(VaziError::new(
                ErrorCode::from_u32(code).unwrap_or(ErrorCode::Internal),
                message,
            ));
        }
    }
    Err(VaziError::new(
        ErrorCode::Internal,
        format!("HTTP {status}: {text}"),
    ))
}

impl RestClient {
    /// One blob HTTP call with bounded retries: 429 (rate limit,
    /// honouring Retry-After up to 65 s, 3 attempts) and, for
    /// idempotent calls only, transient I/O errors (3 attempts).
    /// Chunk PUTs are idempotent server-side for the last chunk, so
    /// retrying them after a lost response is safe.
    fn blob_call(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        content_type: &str,
        extra_headers: &[(String, String)],
        idempotent: bool,
    ) -> Result<RawResponse> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.request_raw(method, path, body, content_type, extra_headers) {
                Ok((429, headers, _)) if attempt < 3 => {
                    let wait = header(&headers, "retry-after")
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(5)
                        .min(65);
                    std::thread::sleep(std::time::Duration::from_secs(wait));
                }
                Ok(result) => return Ok(result),
                Err(e) if idempotent && e.code == ErrorCode::Io && attempt < 3 => {
                    std::thread::sleep(std::time::Duration::from_millis(200 * attempt));
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn blob_json(
        &self,
        method: &str,
        path: &str,
        body: Option<&Json>,
        idempotent: bool,
    ) -> Result<Json> {
        let text = body.map(|b| b.to_string_compact()).unwrap_or_default();
        let (status, _headers, bytes) = self.blob_call(
            method,
            path,
            Some(text.as_bytes()),
            "application/json",
            &[],
            idempotent,
        )?;
        check_status(status, &bytes)?;
        parse_json(&String::from_utf8_lossy(&bytes))
    }

    /// Begin a chunked upload session and return a writer buffering
    /// at most one chunk. Call `finish()` to commit (verifying the
    /// whole-blob CRC-32 server-side) or `abort()` to discard;
    /// abandoned uploads expire server-side (default 1 h).
    pub fn begin_blob_upload(&self, options: &BlobUploadOptions) -> Result<BlobWriter> {
        if let Some(chunk_size) = options.chunk_size {
            if !(MIN_BLOB_CHUNK_SIZE..=MAX_BLOB_CHUNK_SIZE).contains(&chunk_size) {
                return Err(VaziError::invalid(format!(
                    "chunk_size must be {MIN_BLOB_CHUNK_SIZE}..={MAX_BLOB_CHUNK_SIZE}, got {chunk_size}"
                )));
            }
        }
        let mut fields = Vec::new();
        if let Some(name) = &options.name {
            fields.push(("name".to_string(), Json::String(name.clone())));
        }
        if let Some(content_type) = &options.content_type {
            fields.push((
                "content_type".to_string(),
                Json::String(content_type.clone()),
            ));
        }
        if let Some(chunk_size) = options.chunk_size {
            fields.push(("chunk_size".to_string(), Json::u64(chunk_size as u64)));
        }
        if let Some(expected_size) = options.expected_size {
            fields.push(("expected_size".to_string(), Json::u64(expected_size)));
        }
        let json = self.blob_json(
            "POST",
            "/v1/blobs/uploads",
            Some(&Json::Object(fields)),
            false,
        )?;
        let upload_id = json
            .get("upload_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| VaziError::new(ErrorCode::ProtocolError, "begin upload: no upload_id"))?
            .to_string();
        let blob_id = json
            .get("blob_id")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let chunk_size = json
            .get("chunk_size")
            .and_then(|v| v.as_u64())
            .unwrap_or(DEFAULT_BLOB_CHUNK_SIZE as u64) as usize;
        Ok(BlobWriter {
            client: self.clone(),
            upload_id,
            blob_id,
            chunk_size,
            buffer: Vec::with_capacity(chunk_size),
            next_chunk: 0,
            crc_state: 0xFFFF_FFFF,
            total: 0,
            finished: false,
        })
    }

    /// Upload everything readable from `reader` in bounded pieces
    /// (64 KiB read buffer + one chunk buffer; the blob is never
    /// held whole). On error the upload session is aborted
    /// best-effort so no partial blob is left behind.
    pub fn upload_blob_reader<R: Read>(
        &self,
        mut reader: R,
        options: &BlobUploadOptions,
    ) -> Result<BlobMeta> {
        let mut writer = self.begin_blob_upload(options)?;
        let mut piece = [0u8; 64 * 1024];
        let result = (|| -> Result<BlobMeta> {
            loop {
                let n = reader.read(&mut piece)?;
                if n == 0 {
                    break;
                }
                writer.write_all(&piece[..n])?;
            }
            writer.finish()
        })();
        if result.is_err() {
            let _ = writer.abort();
        }
        result
    }

    pub fn blob_meta(&self, id: &str) -> Result<BlobMeta> {
        let json = self.blob_json("GET", &format!("/v1/blobs/{id}"), None, true)?;
        BlobMeta::from_json(&json)
    }

    pub fn list_blobs(&self, limit: usize) -> Result<Vec<BlobMeta>> {
        let json = self.blob_json("GET", &format!("/v1/blobs?limit={limit}"), None, true)?;
        let items = json.get("blobs").and_then(|v| v.as_array()).unwrap_or(&[]);
        items.iter().map(BlobMeta::from_json).collect()
    }

    pub fn delete_blob(&self, id: &str) -> Result<()> {
        self.blob_json("DELETE", &format!("/v1/blobs/{id}"), None, true)?;
        Ok(())
    }

    /// Fetch one bounded byte range (span at most
    /// [`MAX_BLOB_CHUNK_SIZE`]; the server refuses larger spans).
    pub fn blob_range(&self, id: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        let (status, _headers, bytes) = self.blob_call(
            "GET",
            &format!("/v1/blobs/{id}"),
            None,
            "application/octet-stream",
            &[(
                "Range".to_string(),
                format!("bytes={start}-{end_inclusive}"),
            )],
            true,
        )?;
        check_status(status, &bytes)?;
        Ok(bytes)
    }

    fn fetch_chunk(&self, id: &str, index: u64) -> Result<(Vec<u8>, u32)> {
        let (status, headers, bytes) = self.blob_call(
            "GET",
            &format!("/v1/blobs/{id}/chunks/{index}"),
            None,
            "application/octet-stream",
            &[],
            true,
        )?;
        check_status(status, &bytes)?;
        let declared = header(&headers, "x-vazi-chunk-crc32")
            .map(parse_crc_hex)
            .transpose()?;
        let actual = blob_crc32(&bytes);
        if let Some(declared) = declared {
            if declared != actual {
                return Err(VaziError::new(
                    ErrorCode::PageCorrupt,
                    format!(
                        "blob {id} chunk {index} crc32 mismatch in transit: header {} but body hashes to {}",
                        crc_hex(declared),
                        crc_hex(actual)
                    ),
                ));
            }
        }
        Ok((bytes, actual))
    }

    /// Iterate a blob chunk by chunk (each item at most the blob's
    /// chunk size). Per-chunk CRC-32 is verified as chunks arrive;
    /// after the last chunk the iterator yields one final `Err` if
    /// the whole-blob CRC-32 does not match the metadata, otherwise
    /// it ends. Consume it fully to get the whole-blob guarantee.
    pub fn blob_chunks(&self, id: &str) -> Result<BlobChunks> {
        let meta = self.blob_meta(id)?;
        Ok(BlobChunks {
            client: self.clone(),
            meta,
            index: 0,
            crc_state: 0xFFFF_FFFF,
            done: false,
        })
    }

    /// A `Read` over the blob, fetching one chunk at a time.
    /// Whole-blob CRC-32 is verified when EOF is reached; a
    /// mismatch surfaces as an `io::Error` from the final `read`.
    pub fn blob_reader(&self, id: &str) -> Result<BlobReader> {
        Ok(BlobReader {
            chunks: self.blob_chunks(id)?,
            buffer: Vec::new(),
            pos: 0,
        })
    }
}

/// Chunked upload writer: buffers at most one chunk, PUTs each full
/// chunk as it fills. `finish()` flushes the partial tail and
/// commits; dropping without finishing leaves the session to expire
/// server-side (or call `abort()`).
pub struct BlobWriter {
    client: RestClient,
    upload_id: String,
    blob_id: String,
    chunk_size: usize,
    buffer: Vec<u8>,
    next_chunk: u64,
    crc_state: u32,
    total: u64,
    finished: bool,
}

impl BlobWriter {
    pub fn upload_id(&self) -> &str {
        &self.upload_id
    }
    /// The id the blob will have once committed.
    pub fn blob_id(&self) -> &str {
        &self.blob_id
    }
    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }
    pub fn bytes_written(&self) -> u64 {
        self.total
    }

    fn put_buffered(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let chunk_crc = blob_crc32(&self.buffer);
        let (status, _headers, bytes) = self.client.blob_call(
            "PUT",
            &format!(
                "/v1/blobs/uploads/{}/chunks/{}",
                self.upload_id, self.next_chunk
            ),
            Some(&self.buffer),
            "application/octet-stream",
            &[("X-Vazi-Chunk-Crc32".to_string(), crc_hex(chunk_crc))],
            true, // server-side idempotent for the last chunk
        )?;
        check_status(status, &bytes)?;
        self.next_chunk += 1;
        self.buffer.clear();
        Ok(())
    }

    /// Flush the tail chunk and commit. The server re-reads the
    /// stored bytes and verifies size + whole-blob CRC-32 before
    /// publishing; the returned metadata is the committed blob.
    pub fn finish(&mut self) -> Result<BlobMeta> {
        if self.finished {
            return Err(VaziError::invalid("blob upload already finished"));
        }
        self.put_buffered()?;
        let whole_crc = self.crc_state ^ 0xFFFF_FFFF;
        let body = Json::object(vec![("expected_crc32", Json::String(crc_hex(whole_crc)))]);
        let json = self.client.blob_json(
            "POST",
            &format!("/v1/blobs/uploads/{}/commit", self.upload_id),
            Some(&body),
            false,
        )?;
        self.finished = true;
        BlobMeta::from_json(&json)
    }

    /// Discard the upload session and its partial data.
    pub fn abort(&mut self) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        self.client.blob_json(
            "DELETE",
            &format!("/v1/blobs/uploads/{}", self.upload_id),
            None,
            true,
        )?;
        self.finished = true;
        Ok(())
    }
}

impl Write for BlobWriter {
    fn write(&mut self, mut input: &[u8]) -> std::io::Result<usize> {
        let written = input.len();
        self.crc_state = crc32_update(self.crc_state, input);
        self.total += input.len() as u64;
        // Consume the caller's slice in bounded pieces: top up the
        // chunk buffer, PUT when full, never copy more than one
        // chunk regardless of how large `input` is.
        while !input.is_empty() {
            let room = self.chunk_size - self.buffer.len();
            let take = room.min(input.len());
            self.buffer.extend_from_slice(&input[..take]);
            input = &input[take..];
            if self.buffer.len() == self.chunk_size {
                self.put_buffered()
                    .map_err(|e| std::io::Error::other(e.message))?;
            }
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        // Only full chunks are sent eagerly; a partial tail stays
        // buffered until finish() so chunk boundaries stay aligned
        // to chunk_size (the server treats a short chunk as final).
        Ok(())
    }
}

/// Iterator over a blob's chunks; see [`RestClient::blob_chunks`].
pub struct BlobChunks {
    client: RestClient,
    meta: BlobMeta,
    index: u64,
    crc_state: u32,
    done: bool,
}

impl BlobChunks {
    pub fn meta(&self) -> &BlobMeta {
        &self.meta
    }
}

impl Iterator for BlobChunks {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Result<Vec<u8>>> {
        if self.done {
            return None;
        }
        if self.index >= self.meta.chunk_count {
            self.done = true;
            let whole_crc = self.crc_state ^ 0xFFFF_FFFF;
            if whole_crc != self.meta.crc32 {
                return Some(Err(VaziError::new(
                    ErrorCode::PageCorrupt,
                    format!(
                        "blob {} whole-blob crc32 mismatch: metadata {} but downloaded data hashes to {}",
                        self.meta.id,
                        crc_hex(self.meta.crc32),
                        crc_hex(whole_crc)
                    ),
                )));
            }
            return None;
        }
        match self.client.fetch_chunk(&self.meta.id, self.index) {
            Ok((bytes, _chunk_crc)) => {
                debug_assert!(bytes.len() <= self.meta.chunk_size);
                self.crc_state = crc32_update(self.crc_state, &bytes);
                self.index += 1;
                Some(Ok(bytes))
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}

/// `Read` adapter over [`BlobChunks`]; holds at most one chunk.
pub struct BlobReader {
    chunks: BlobChunks,
    buffer: Vec<u8>,
    pos: usize,
}

impl BlobReader {
    pub fn meta(&self) -> &BlobMeta {
        self.chunks.meta()
    }
}

impl Read for BlobReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.pos >= self.buffer.len() {
            match self.chunks.next() {
                Some(Ok(chunk)) => {
                    self.buffer = chunk;
                    self.pos = 0;
                    if self.buffer.is_empty() {
                        return Ok(0);
                    }
                }
                Some(Err(e)) => {
                    return Err(std::io::Error::other(e.message));
                }
                None => return Ok(0),
            }
        }
        let n = (self.buffer.len() - self.pos).min(out.len());
        out[..n].copy_from_slice(&self.buffer[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_known_vectors() {
        assert_eq!(blob_crc32(b""), 0);
        assert_eq!(blob_crc32(b"123456789"), 0xCBF4_3926);
    }
}
