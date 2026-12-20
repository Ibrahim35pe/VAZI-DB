//! Streaming blob API end-to-end: Rust SDK chunked upload/download
//! against a live server (auth roles, bounded chunks, CRC-32,
//! range, abort, delete), plus an ignored >100 MiB heavy test that
//! never materialises the blob on either side of the test itself.
//!
//! Heavy proof:
//!   cargo test -p vazi-rs --test blob_streaming -- --ignored --nocapture

use std::io::{Cursor, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_core::Crc32;
use vazi_protocol::Role;
use vazi_rs::blob::blob_crc32;
use vazi_rs::{BlobUploadOptions, RestClient};
use vazi_server::auth::AuthStore;
use vazi_server::tokens::TokenStore;
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "blob-admin-pw";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-blob-sdk-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[allow(dead_code)] // admin client kept for parity/debug
struct Fixture {
    dir: PathBuf,
    handle: ServerHandle,
    admin: RestClient,
    writer: RestClient,
    other_writer: RestClient,
    reader: RestClient,
    anonymous: RestClient,
}

fn fixture(tag: &str) -> Fixture {
    let dir = temp_dir(tag);
    let auth = AuthStore::open(&dir, 1000).unwrap();
    auth.create_user("admin", ADMIN_PW, Role::Admin).unwrap();
    let tokens = TokenStore::open(&dir).unwrap();
    let (_, admin_token) = tokens.create("blob-admin", Role::Admin, None).unwrap();
    let (_, writer_token) = tokens.create("blob-writer", Role::ReadWrite, None).unwrap();
    let (_, other_token) = tokens.create("blob-other", Role::ReadWrite, None).unwrap();
    let (_, reader_token) = tokens.create("blob-reader", Role::ReadOnly, None).unwrap();
    let handle = start(ServerConfig {
        port: 0,
        data_dir: dir.clone(),
        pbkdf2_iterations: 1000,
        http_port: Some(0),
        // Chunked transfer is many small requests; lift the
        // per-minute budget for the heavy test (documented knob).
        rate_limit_per_minute: 0,
        ..Default::default()
    })
    .unwrap();
    let port = handle.http_addr.unwrap().port();
    let client = |token: &str| RestClient::new("127.0.0.1", port).bearer(token);
    Fixture {
        admin: client(&admin_token),
        writer: client(&writer_token),
        other_writer: client(&other_token),
        reader: client(&reader_token),
        anonymous: RestClient::new("127.0.0.1", port),
        dir,
        handle,
    }
}

impl Fixture {
    fn finish(self) {
        self.handle.shutdown();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Deterministic byte at absolute position `pos` (no stored payload).
fn pattern_byte(pos: u64) -> u8 {
    ((pos.wrapping_mul(2_654_435_761) >> 24) ^ (pos >> 8)) as u8
}

fn payload(len: usize) -> Vec<u8> {
    (0..len as u64).map(pattern_byte).collect()
}

/// A `Read` that generates `len` pattern bytes on the fly: the
/// heavy test's source never exists whole in RAM.
struct GenReader {
    pos: u64,
    len: u64,
}

impl Read for GenReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let remaining = self.len - self.pos;
        let n = remaining.min(out.len() as u64) as usize;
        for (i, slot) in out[..n].iter_mut().enumerate() {
            *slot = pattern_byte(self.pos + i as u64);
        }
        self.pos += n as u64;
        Ok(n)
    }
}

fn expected_crc(len: u64) -> u32 {
    let mut crc = Crc32::new();
    let mut reader = GenReader { pos: 0, len };
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        crc.update(&buf[..n]);
    }
    crc.finish()
}

#[test]
fn blob_upload_download_range_roles_and_delete() {
    let fx = fixture("small");
    let chunk_size = 256 * 1024;
    let data = payload(chunk_size * 3 + 12_345);
    let meta = fx
        .writer
        .upload_blob_reader(
            Cursor::new(&data),
            &BlobUploadOptions {
                name: Some("clip.mp4".into()),
                content_type: Some("video/mp4".into()),
                chunk_size: Some(chunk_size),
                expected_size: Some(data.len() as u64),
            },
        )
        .unwrap();
    assert_eq!(meta.size, data.len() as u64);
    assert_eq!(meta.chunk_count, 4);
    assert_eq!(meta.chunk_size, chunk_size);
    assert_eq!(meta.crc32, blob_crc32(&data));
    assert_eq!(meta.name.as_deref(), Some("clip.mp4"));

    // Chunk iterator: bounded pieces, exact reassembly. Read-only
    // role may download.
    let mut joined = Vec::new();
    let mut pieces = 0;
    for chunk in fx.reader.blob_chunks(&meta.id).unwrap() {
        let chunk = chunk.unwrap();
        assert!(chunk.len() <= chunk_size, "chunk bound violated");
        pieces += 1;
        joined.extend_from_slice(&chunk);
    }
    assert_eq!(pieces, 4);
    assert_eq!(joined, data);

    // BlobReader with small reads.
    let mut reader = fx.reader.blob_reader(&meta.id).unwrap();
    let mut via_reader = Vec::new();
    let mut buf = [0u8; 100_000];
    loop {
        let n = reader.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        via_reader.extend_from_slice(&buf[..n]);
    }
    assert_eq!(via_reader, data);

    // Bounded range across a chunk boundary.
    let start = (chunk_size - 10) as u64;
    let slice = fx.reader.blob_range(&meta.id, start, start + 20).unwrap();
    assert_eq!(slice, data[start as usize..=start as usize + 20]);

    // List + meta.
    assert_eq!(fx.reader.list_blobs(10).unwrap().len(), 1);
    assert_eq!(fx.reader.blob_meta(&meta.id).unwrap().id, meta.id);

    // Roles: read-only cannot upload or delete; a different
    // readwrite identity cannot delete someone else's blob;
    // anonymous cannot even read metadata.
    let denied = fx
        .reader
        .upload_blob_reader(Cursor::new(b"x"), &BlobUploadOptions::default());
    assert_eq!(
        denied.unwrap_err().code,
        vazi_core::ErrorCode::PermissionDenied
    );
    assert!(fx.reader.delete_blob(&meta.id).is_err());
    assert!(fx.other_writer.delete_blob(&meta.id).is_err());
    assert_eq!(
        fx.anonymous.blob_meta(&meta.id).unwrap_err().code,
        vazi_core::ErrorCode::AuthenticationFailed
    );

    // Owner deletes; metadata then 404s.
    fx.writer.delete_blob(&meta.id).unwrap();
    assert!(fx.writer.blob_meta(&meta.id).is_err());
    assert_eq!(fx.writer.list_blobs(10).unwrap().len(), 0);
    fx.finish();
}

#[test]
fn blob_writer_abort_and_oversize_chunk_rejected() {
    let fx = fixture("abort");
    // Writer API: partial data, then abort leaves nothing behind.
    let mut writer = fx
        .writer
        .begin_blob_upload(&BlobUploadOptions {
            chunk_size: Some(64 * 1024),
            ..Default::default()
        })
        .unwrap();
    writer.write_all(&payload(100_000)).unwrap();
    let blob_id = writer.blob_id().to_string();
    writer.abort().unwrap();
    assert!(fx.writer.blob_meta(&blob_id).is_err());
    assert_eq!(fx.writer.list_blobs(10).unwrap().len(), 0);

    // A chunk larger than the negotiated chunk_size is a 413, and a
    // body over the 8 MiB hard cap is rejected by the HTTP layer
    // before buffering (also 413).
    let mut writer = fx
        .writer
        .begin_blob_upload(&BlobUploadOptions {
            chunk_size: Some(64 * 1024),
            ..Default::default()
        })
        .unwrap();
    let upload_id = writer.upload_id().to_string();
    let (status, _h, _b) = fx
        .writer
        .request_raw(
            "PUT",
            &format!("/v1/blobs/uploads/{upload_id}/chunks/0"),
            Some(&payload(128 * 1024)),
            "application/octet-stream",
            &[],
        )
        .unwrap();
    assert_eq!(status, 413);
    let (status, _h, _b) = fx
        .writer
        .request_raw(
            "PUT",
            &format!("/v1/blobs/uploads/{upload_id}/chunks/0"),
            Some(&payload(8 * 1024 * 1024 + 1)),
            "application/octet-stream",
            &[],
        )
        .unwrap();
    assert_eq!(status, 413);
    writer.abort().unwrap();

    // Empty blob round-trips.
    let meta = fx
        .writer
        .upload_blob_reader(Cursor::new(Vec::<u8>::new()), &BlobUploadOptions::default())
        .unwrap();
    assert_eq!(meta.size, 0);
    assert_eq!(meta.chunk_count, 0);
    assert_eq!(fx.writer.blob_chunks(&meta.id).unwrap().count(), 0);
    fx.writer.delete_blob(&meta.id).unwrap();
    fx.finish();
}

/// Over-100 MiB end-to-end without materialising the blob in the test,
/// the SDK, or (by chunk-bounded design) the server: source is a
/// generator, upload buffers one 1 MiB chunk, download verifies
/// pattern + CRC-32 chunk by chunk.
#[test]
#[ignore = "heavy: transfers 128 MiB; run with --ignored"]
fn blob_128mib_streaming_round_trip() {
    let fx = fixture("heavy");
    let len: u64 = 128 * 1024 * 1024 + 12_345;
    let started = std::time::Instant::now();
    let meta = fx
        .writer
        .upload_blob_reader(
            GenReader { pos: 0, len },
            &BlobUploadOptions {
                name: Some("heavy.bin".into()),
                content_type: Some("application/octet-stream".into()),
                chunk_size: Some(1024 * 1024),
                expected_size: Some(len),
            },
        )
        .unwrap();
    let upload_elapsed = started.elapsed();
    assert_eq!(meta.size, len);
    assert_eq!(meta.chunk_count, 129);
    assert_eq!(meta.crc32, expected_crc(len));

    // The blob is one file on disk next to the database.
    let on_disk = fx.dir.join("blobs").join(format!("{}.blob", meta.id));
    assert_eq!(std::fs::metadata(&on_disk).unwrap().len(), len);

    let started = std::time::Instant::now();
    let mut crc = Crc32::new();
    let mut pos: u64 = 0;
    let mut chunks = 0u64;
    for chunk in fx.reader.blob_chunks(&meta.id).unwrap() {
        let chunk = chunk.unwrap();
        assert!(
            chunk.len() <= 1024 * 1024,
            "download chunk exceeds the 1 MiB bound"
        );
        for (i, &byte) in chunk.iter().enumerate() {
            assert_eq!(
                byte,
                pattern_byte(pos + i as u64),
                "byte at {}",
                pos + i as u64
            );
        }
        crc.update(&chunk);
        pos += chunk.len() as u64;
        chunks += 1;
    }
    assert_eq!(pos, len);
    assert_eq!(chunks, 129);
    assert_eq!(crc.finish(), meta.crc32);
    println!(
        "128 MiB blob: upload {upload_elapsed:?}, download+verify {:?}",
        started.elapsed()
    );
    fx.writer.delete_blob(&meta.id).unwrap();
    fx.finish();
}
