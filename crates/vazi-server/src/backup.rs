//! Phase B hot backup: consistent snapshot of the running server.
//!
//! `create_hot_backup` checkpoints and copies `data.vazi`/`wal.log`
//! plus the cold tier (`cold/manifest` + `cold/seg-*.bin`, where
//! demoted records live exclusively) under the engine lock (writers
//! block during the copy — the stated trade-off), then adds
//! users/tokens/audit files, every committed streaming-blob pair
//! (`blobs/<id>.blob` + `blobs/<id>.meta.json`, copied under the
//! blob-store lock so pairs cannot tear; incomplete uploads are
//! excluded), `manifest.txt` (with `blobs=<count>,<bytes>` and
//! `cold=<count>,<bytes>` lines) and `SHA256SUMS` in the same
//! format `vazi backup restore` consumes. Blob and cold files are
//! listed in `files=` with backup-relative paths, so they are
//! covered by SHA256SUMS and by backup encryption like every other
//! payload — a restore-by-list must never drop the cold tier.
//! With `encrypt`, every payload file is sealed ChaCha20-Poly1305
//! (Argon2id KDF from `VAZI_BACKUP_PASSPHRASE` in the server's
//! environment — the passphrase never travels over the API).
//! Unlike offline `backup create`, a hot backup has no `logical.sql`
//! export; run `vazi backup export` separately if you need one.
//!
//! Continuous WAL archiving (`wal_archive_dir`): the archiver thread
//! periodically snapshots the *complete-frame prefix* of the live
//! `wal.log` into the archive directory as
//! `wal-<first_lsn>-<last_lsn>.log` plus a `.sha256` sidecar —
//! exactly the format `vazi backup archive-wal` writes and
//! `vazi backup restore --wal-archive <file> [--target-lsn N]`
//! consumes, so each archive file is a self-contained segment from
//! the last checkpoint. Partial/torn tail frames are never
//! archived (the snapshot is cut at the last CRC-valid, AEAD-valid
//! frame boundary; a writer appending concurrently can only extend
//! the file past the snapshot). Within one segment (same first
//! LSN), a newer snapshot supersedes older ones — it contains
//! every frame they do, and `--target-lsn` filters — so superseded
//! files the archiver created are removed, keeping one file per
//! segment. A checkpoint starts a new segment (higher first LSN);
//! earlier segment files are kept, and restore can chain several
//! `--wal-archive` files (plaintext) or use the latest segment
//! with a base backup taken after the checkpoint. See
//! docs/OPERATIONS.md for the PITR procedure and its limits.

use crate::Shared;
use std::path::{Path, PathBuf};
use vazi_core::{Result, VaziError};
use vazi_protocol::crypto;

pub(crate) struct HotBackupInfo {
    pub dest: PathBuf,
    pub base_lsn: u64,
    pub encrypted: bool,
    pub files: Vec<String>,
}

pub(crate) fn create_hot_backup(
    shared: &Shared,
    dest: &Path,
    encrypt: bool,
) -> Result<HotBackupInfo> {
    if dest.exists()
        && std::fs::read_dir(dest)
            .map(|mut d| d.next().is_some())
            .unwrap_or(false)
    {
        return Err(VaziError::invalid(format!(
            "backup destination {} already exists and is not empty",
            dest.display()
        )));
    }
    std::fs::create_dir_all(dest)?;
    let base_lsn = shared.db().engine().hot_snapshot(dest)?;
    let mut copied: Vec<String> = ["data.vazi", "wal.log"]
        .iter()
        .filter(|name| dest.join(name).exists())
        .map(|name| name.to_string())
        .collect();
    // Cold tier: hot_snapshot already copied cold/ consistently
    // under the engine lock, but the files only survive
    // manifest/SHA256SUMS/encryption/restore if they are listed
    // here like every other payload (demoted records exist ONLY
    // in these segments). Enumerate what the snapshot actually
    // wrote, sorted for a stable manifest.
    let mut cold_files: Vec<String> = Vec::new();
    let mut cold_bytes: u64 = 0;
    let cold_dir = dest.join("cold");
    if cold_dir.is_dir() {
        let mut names: Vec<String> = Vec::new();
        for entry in std::fs::read_dir(&cold_dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                let name = entry.file_name().to_string_lossy().into_owned();
                // files= is comma-separated and SHA256SUMS is
                // line-based: a name that cannot be represented
                // must fail the backup loudly, never corrupt the
                // manifest or silently drop a cold segment.
                if name.is_empty()
                    || name.contains([',', '\n', '\r', '\\'])
                    || entry.file_name().to_str().is_none()
                {
                    return Err(VaziError::invalid(format!(
                        "cold tier file name {name:?} cannot be listed in a backup manifest; refusing to take an incomplete backup"
                    )));
                }
                cold_bytes += entry.metadata()?.len();
                names.push(name);
            }
        }
        names.sort();
        cold_files = names.iter().map(|name| format!("cold/{name}")).collect();
    }
    copied.extend(cold_files.iter().cloned());
    // Users/tokens/audit live in the data-dir root, NOT in the
    // database directory: in consensus mode the database is
    // <data_dir>/db while auth state stays at <data_dir>, and
    // copying from db().dir() silently omitted them.
    for name in ["users.vazi", "tokens.vazi", "audit.log"] {
        let src = shared.config.data_dir.join(name);
        if src.exists() {
            std::fs::copy(&src, dest.join(name))?;
            copied.push(name.to_string());
        }
    }
    // Committed streaming blobs, copied under the blob-store lock
    // (pairs cannot tear; uploads/ excluded; CRC-verified). A blob
    // committed after the checkpoint above is included with its
    // commit_lsn stamp; PITR restore filters by that stamp.
    let blobs = shared.blobs.snapshot_committed(&dest.join("blobs"))?;
    copied.extend(blobs.files.iter().cloned());
    let stored = if encrypt {
        let passphrase = std::env::var("VAZI_BACKUP_PASSPHRASE")
            .ok()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                VaziError::invalid(
                    "encrypted hot backup needs VAZI_BACKUP_PASSPHRASE in the server environment",
                )
            })?;
        seal_files(dest, &copied, &passphrase)?
    } else {
        copied
    };
    let revision = shared
        .db()
        .active_schema_revision()
        .map(|r| r.id.0.to_string())
        .unwrap_or_else(|| "-".into());
    let manifest = format!(
        "format=vazi-backup-v1\ntype=full\nhot=true\ncreated_at_micros={}\ndatabase={}\nbase_lsn={base_lsn}\nthrough_lsn={base_lsn}\nschema_revision={revision}\nencrypted={encrypt}\nvazi_version={}\nblobs={},{}\ncold={},{}\nfiles={}\n",
        vazi_core::audit::now_micros(),
        shared.db().database_name(),
        env!("CARGO_PKG_VERSION"),
        blobs.count,
        blobs.bytes,
        cold_files.len(),
        cold_bytes,
        stored.join(",")
    );
    std::fs::write(dest.join("manifest.txt"), manifest)?;
    let mut summed = stored.clone();
    summed.push("manifest.txt".into());
    let mut lines = String::new();
    for name in &summed {
        // Stream the hash: media-sized payloads must not be
        // buffered whole just to checksum them.
        lines.push_str(&format!(
            "{}  {}\n",
            crypto::hex(&sha256_file(&dest.join(name))?),
            name
        ));
    }
    std::fs::write(dest.join("SHA256SUMS"), lines)?;
    Ok(HotBackupInfo {
        dest: dest.to_path_buf(),
        base_lsn,
        encrypted: encrypt,
        files: stored,
    })
}

/// SHA-256 of a file, streamed in bounded pieces.
pub(crate) fn sha256_file(path: &Path) -> Result<[u8; 32]> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = crypto::Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize())
}

fn seal_files(dir: &Path, files: &[String], passphrase: &str) -> Result<Vec<String>> {
    let salt = vazi_crypto::random_bytes(16)?;
    let key = vazi_crypto::derive_key(passphrase, &salt, vazi_crypto::Argon2Params::default())?;
    let mut stored = Vec::new();
    for name in files {
        let src = std::fs::File::open(dir.join(name))?;
        let enc_name = format!("{name}.enc");
        let dst = std::fs::File::create(dir.join(&enc_name))?;
        vazi_crypto::seal_stream(&key, &salt, src, dst)?;
        std::fs::remove_file(dir.join(name))?;
        stored.push(enc_name);
    }
    Ok(stored)
}

/// One archived WAL segment snapshot.
pub(crate) struct ArchivedWal {
    pub first_lsn: u64,
    pub last_lsn: u64,
    pub path: PathBuf,
    pub bytes: usize,
}

/// Parse `wal-<first>-<last>.log` archive file names.
fn parse_archive_name(name: &str) -> Option<(u64, u64)> {
    let stem = name.strip_prefix("wal-")?.strip_suffix(".log")?;
    let (first, last) = stem.split_once('-')?;
    Some((first.parse().ok()?, last.parse().ok()?))
}

/// Highest-LSN archive range already present in `archive_dir`
/// (used to avoid rewriting an unchanged snapshot after restart).
pub(crate) fn latest_archived_range(archive_dir: &Path) -> Option<(u64, u64)> {
    let mut best: Option<(u64, u64)> = None;
    if let Ok(entries) = std::fs::read_dir(archive_dir) {
        for entry in entries.flatten() {
            if let Some(range) = parse_archive_name(&entry.file_name().to_string_lossy()) {
                if best.map(|(_, last)| range.1 > last).unwrap_or(true) {
                    best = Some(range);
                }
            }
        }
    }
    best
}

/// Snapshot the complete-frame prefix of `<data_dir>/wal.log` into
/// `archive_dir`, unless it is unchanged since `last_archived` or
/// holds no complete frame. Writes via temp file + fsync + atomic
/// rename (+ `.sha256` sidecar, directory fsync), so a crash never
/// leaves a torn archive under its final name. Returns the new
/// archive, or `None` when there was nothing new to archive.
pub(crate) fn archive_wal_snapshot(
    data_dir: &Path,
    archive_dir: &Path,
    key: Option<&vazi_crypto::AeadKey>,
    last_archived: &mut Option<(u64, u64)>,
) -> Result<Option<ArchivedWal>> {
    let wal_path = data_dir.join("wal.log");
    let data = match std::fs::read(&wal_path) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let Some(snapshot) = vazi_wal::snapshot_range(&data, key)? else {
        return Ok(None);
    };
    let range = (snapshot.first_lsn, snapshot.last_lsn);
    if *last_archived == Some(range) {
        return Ok(None);
    }
    std::fs::create_dir_all(archive_dir)?;
    let name = format!("wal-{}-{}.log", snapshot.first_lsn, snapshot.last_lsn);
    let dest = archive_dir.join(&name);
    let payload = &data[..snapshot.valid_len];
    // Temp name in the same directory: rename stays atomic and on
    // one filesystem. Pid + range make collisions with a second
    // archiver (misconfiguration) harmless overwrites of identical
    // content rather than torn files.
    let tmp = archive_dir.join(format!(".{name}.tmp-{}", std::process::id()));
    let write_result = (|| -> Result<()> {
        use std::io::Write as _;
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(payload)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, &dest)?;
        let sidecar_tmp = archive_dir.join(format!(".{name}.sha256.tmp-{}", std::process::id()));
        std::fs::write(
            &sidecar_tmp,
            format!("{}  {name}\n", crypto::hex(&crypto::sha256(payload))),
        )?;
        std::fs::rename(&sidecar_tmp, archive_dir.join(format!("{name}.sha256")))?;
        vazi_storage::sync_dir(archive_dir)?;
        Ok(())
    })();
    if let Err(e) = write_result {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    // Remove superseded snapshots of the same segment (same first
    // LSN, smaller last LSN): the new file contains all their
    // frames, and PITR targets inside it via --target-lsn.
    if let Ok(entries) = std::fs::read_dir(archive_dir) {
        for entry in entries.flatten() {
            let file_name = entry.file_name().to_string_lossy().into_owned();
            if let Some((first, last)) = parse_archive_name(&file_name) {
                if first == snapshot.first_lsn && last < snapshot.last_lsn {
                    let _ = std::fs::remove_file(entry.path());
                    let _ = std::fs::remove_file(archive_dir.join(format!("{file_name}.sha256")));
                }
            }
        }
    }
    *last_archived = Some(range);
    Ok(Some(ArchivedWal {
        first_lsn: snapshot.first_lsn,
        last_lsn: snapshot.last_lsn,
        path: dest,
        bytes: payload.len(),
    }))
}
