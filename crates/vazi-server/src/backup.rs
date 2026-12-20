//! Phase B hot backup: consistent snapshot of the running server.
//!
//! `create_hot_backup` checkpoints and copies `data.vazi`/`wal.log`
//! under the engine lock (writers block during the copy — the stated
//! trade-off), then adds users/tokens/audit files, `manifest.txt` and
//! `SHA256SUMS` in the same format `vazi backup restore` consumes.
//! With `encrypt`, every payload file is sealed ChaCha20-Poly1305
//! (Argon2id KDF from `VAZI_BACKUP_PASSPHRASE` in the server's
//! environment — the passphrase never travels over the API).
//! Unlike offline `backup create`, a hot backup has no `logical.sql`
//! export; run `vazi backup export` separately if you need one.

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
    let base_lsn = shared.db.engine().hot_snapshot(dest)?;
    let mut copied: Vec<String> = ["data.vazi", "wal.log"]
        .iter()
        .filter(|name| dest.join(name).exists())
        .map(|name| name.to_string())
        .collect();
    for name in ["users.vazi", "tokens.vazi", "audit.log"] {
        let src = shared.db.dir().join(name);
        if src.exists() {
            std::fs::copy(&src, dest.join(name))?;
            copied.push(name.to_string());
        }
    }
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
        .db
        .active_schema_revision()
        .map(|r| r.id.0.to_string())
        .unwrap_or_else(|| "-".into());
    let manifest = format!(
        "format=vazi-backup-v1\ntype=full\nhot=true\ncreated_at_micros={}\ndatabase={}\nbase_lsn={base_lsn}\nthrough_lsn={base_lsn}\nschema_revision={revision}\nencrypted={encrypt}\nvazi_version={}\nfiles={}\n",
        vazi_core::audit::now_micros(),
        shared.db.database_name(),
        env!("CARGO_PKG_VERSION"),
        stored.join(",")
    );
    std::fs::write(dest.join("manifest.txt"), manifest)?;
    let mut summed = stored.clone();
    summed.push("manifest.txt".into());
    let mut lines = String::new();
    for name in &summed {
        let data = std::fs::read(dest.join(name))?;
        lines.push_str(&format!(
            "{}  {}\n",
            crypto::hex(&crypto::sha256(&data)),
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
