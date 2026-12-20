//! Auth store: users with roles, passwords hashed with **Argon2id**
//! (RustCrypto `argon2` crate via `vazi-crypto`, PHC string storage,
//! OWASP parameters m=19MiB/t=2/p=1 by default). Stored as a
//! line-oriented file `<data_dir>/users.vazi` written atomically
//! (tmp + rename, 0600 on Unix). No password is ever hardcoded or
//! stored in plaintext; the first admin is created from CLI/env
//! (`VAZI_ADMIN_PASSWORD`) only.
//!
//! Legacy rows written by pre-Phase-B builds
//! (`user \t role \t pbkdf2-hmac-sha256 \t iterations \t salt-hex \t
//! hash-hex`) still verify, and are **transparently rehashed to
//! Argon2id on the next successful login** (the only moment the
//! plaintext is available). New/changed passwords are always Argon2id.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_crypto::Argon2Params;
use vazi_protocol::crypto;
use vazi_protocol::Role;

/// Legacy PBKDF2 iteration default; only used to verify (and then
/// migrate) pre-Phase-B password hashes.
pub const DEFAULT_ITERATIONS: u32 = 210_000;
pub const ALGO: &str = "argon2id";
pub const LEGACY_ALGO: &str = "pbkdf2-hmac-sha256";

#[derive(Debug, Clone)]
pub enum PasswordHash {
    /// PHC string `$argon2id$v=19$m=...,t=...,p=...$salt$hash`.
    Argon2id(String),
    /// Pre-Phase-B PBKDF2-HMAC-SHA256; migrated on successful login.
    LegacyPbkdf2 {
        iterations: u32,
        salt: Vec<u8>,
        hash: [u8; 32],
    },
}

#[derive(Debug, Clone)]
pub struct User {
    pub username: String,
    pub role: Role,
    pub password_hash: PasswordHash,
}

pub struct AuthStore {
    path: PathBuf,
    users: Mutex<Vec<User>>,
    /// (mtime, len) of the file as last loaded; `vazi user create`
    /// while the server runs must be picked up without a restart.
    loaded_stamp: Mutex<Option<(std::time::SystemTime, u64)>>,
    /// Legacy PBKDF2 iterations (dummy-work cost for unknown users
    /// only when no Argon2 dummy is available; kept for config compat).
    pub default_iterations: u32,
    pub argon2_params: Argon2Params,
    /// PHC of a random throwaway password, verified against for unknown
    /// usernames so timing does not enumerate users.
    dummy_phc: String,
}

impl AuthStore {
    pub fn path_in(data_dir: &Path) -> PathBuf {
        data_dir.join("users.vazi")
    }

    pub fn open(data_dir: &Path, default_iterations: u32) -> Result<AuthStore> {
        Self::open_with_params(data_dir, default_iterations, Argon2Params::default())
    }

    pub fn open_with_params(
        data_dir: &Path,
        default_iterations: u32,
        argon2_params: Argon2Params,
    ) -> Result<AuthStore> {
        std::fs::create_dir_all(data_dir)?;
        vazi_core::migrate_legacy_data_files(data_dir);
        let path = Self::path_in(data_dir);
        let users = if path.exists() {
            parse_users(&std::fs::read_to_string(&path)?)?
        } else {
            Vec::new()
        };
        let stamp = file_stamp(&path);
        let dummy_password = crypto::hex(&vazi_crypto::random_bytes(24)?);
        let dummy_phc = vazi_crypto::hash_password(&dummy_password, argon2_params)?;
        Ok(AuthStore {
            path,
            users: Mutex::new(users),
            loaded_stamp: Mutex::new(stamp),
            default_iterations: default_iterations.max(1),
            argon2_params,
            dummy_phc,
        })
    }

    fn reload_if_changed(&self) {
        let stamp = file_stamp(&self.path);
        let mut loaded = self.loaded_stamp.lock().unwrap();
        if stamp != *loaded {
            if let Ok(text) = std::fs::read_to_string(&self.path) {
                if let Ok(users) = parse_users(&text) {
                    *self.users.lock().unwrap() = users;
                    *loaded = stamp;
                }
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.reload_if_changed();
        self.users.lock().unwrap().is_empty()
    }

    pub fn list(&self) -> Vec<(String, Role)> {
        self.reload_if_changed();
        self.users
            .lock()
            .unwrap()
            .iter()
            .map(|u| (u.username.clone(), u.role))
            .collect()
    }

    /// Create or replace a user (always Argon2id). Username: 1-64
    /// chars, no whitespace/tab.
    pub fn create_user(&self, username: &str, password: &str, role: Role) -> Result<()> {
        self.reload_if_changed();
        if username.is_empty()
            || username.len() > 64
            || username.chars().any(|c| c.is_whitespace() || c == '\t')
        {
            return Err(VaziError::invalid(format!("invalid username {username:?}")));
        }
        if password.len() < 8 {
            return Err(VaziError::invalid("password must be at least 8 characters"));
        }
        let phc = vazi_crypto::hash_password(password, self.argon2_params)?;
        let user = User {
            username: username.to_string(),
            role,
            password_hash: PasswordHash::Argon2id(phc),
        };
        let mut users = self.users.lock().unwrap();
        users.retain(|u| u.username != username);
        users.push(user);
        self.persist(&users)
    }

    /// Delete a user by name. Returns false if no such user.
    pub fn delete_user(&self, username: &str) -> Result<bool> {
        self.reload_if_changed();
        let mut users = self.users.lock().unwrap();
        let before = users.len();
        users.retain(|u| u.username != username);
        if users.len() == before {
            return Ok(false);
        }
        self.persist(&users)?;
        Ok(true)
    }

    /// Verify credentials; returns the role. Unknown user and wrong
    /// password produce the same error and comparable work (a dummy
    /// Argon2id verify) to avoid username enumeration by timing.
    /// A successful login against a legacy PBKDF2 hash (or Argon2id
    /// parameters weaker than configured) transparently rehashes to
    /// current Argon2id parameters and persists.
    pub fn verify(&self, username: &str, password: &str) -> Result<Role> {
        self.reload_if_changed();
        let found = {
            let users = self.users.lock().unwrap();
            users.iter().find(|u| u.username == username).cloned()
        };
        match found {
            Some(user) => {
                let (ok, needs_upgrade) = match &user.password_hash {
                    PasswordHash::Argon2id(phc) => (
                        vazi_crypto::verify_password(password, phc)?,
                        vazi_crypto::needs_rehash(phc, self.argon2_params),
                    ),
                    PasswordHash::LegacyPbkdf2 {
                        iterations,
                        salt,
                        hash,
                    } => {
                        let candidate =
                            crypto::pbkdf2_hmac_sha256(password.as_bytes(), salt, *iterations);
                        (crypto::ct_eq(&candidate, hash), true)
                    }
                };
                if !ok {
                    return Err(auth_failed());
                }
                if needs_upgrade {
                    // Best-effort migration: a persist failure must not
                    // lock the user out of a correct login, but it is
                    // logged loudly.
                    match vazi_crypto::hash_password(password, self.argon2_params) {
                        Ok(phc) => {
                            let mut users = self.users.lock().unwrap();
                            if let Some(stored) =
                                users.iter_mut().find(|u| u.username == username)
                            {
                                stored.password_hash = PasswordHash::Argon2id(phc);
                                if let Err(e) = self.persist(&users) {
                                    eprintln!(
                                        "level=warn event=password_hash_migration_failed user={username} error=\"{e}\""
                                    );
                                } else {
                                    eprintln!(
                                        "level=info event=password_hash_migrated user={username} algo=argon2id"
                                    );
                                }
                            }
                        }
                        Err(e) => eprintln!(
                            "level=warn event=password_hash_migration_failed user={username} error=\"{e}\""
                        ),
                    }
                }
                Ok(user.role)
            }
            None => {
                let _ = vazi_crypto::verify_password(password, &self.dummy_phc);
                Err(auth_failed())
            }
        }
    }

    fn persist(&self, users: &[User]) -> Result<()> {
        let mut text = String::from("# VAZI users v2 - do not edit by hand\n");
        for u in users {
            match &u.password_hash {
                PasswordHash::Argon2id(phc) => {
                    text.push_str(&format!(
                        "{}\t{}\t{}\t{}\n",
                        u.username,
                        u.role.as_str(),
                        ALGO,
                        phc
                    ));
                }
                PasswordHash::LegacyPbkdf2 {
                    iterations,
                    salt,
                    hash,
                } => {
                    text.push_str(&format!(
                        "{}\t{}\t{}\t{}\t{}\t{}\n",
                        u.username,
                        u.role.as_str(),
                        LEGACY_ALGO,
                        iterations,
                        crypto::hex(salt),
                        crypto::hex(hash)
                    ));
                }
            }
        }
        let tmp = self.path.with_extension("vazi.tmp");
        std::fs::write(&tmp, text)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp, &self.path)?;
        *self.loaded_stamp.lock().unwrap() = file_stamp(&self.path);
        Ok(())
    }
}

fn file_stamp(path: &Path) -> Option<(std::time::SystemTime, u64)> {
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.modified().ok()?, meta.len()))
}

fn auth_failed() -> VaziError {
    VaziError::new(
        ErrorCode::AuthenticationFailed,
        "authentication failed (unknown user or wrong password)",
    )
}

fn parse_users(text: &str) -> Result<Vec<User>> {
    let mut users = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = line.split('\t').collect();
        let corrupt =
            |what: &str| VaziError::encoding(format!("corrupt users file ({what}): {line:?}"));
        let password_hash = match parts.get(2).copied() {
            Some(ALGO) if parts.len() == 4 => {
                // Validate the PHC now so a corrupt store fails at open.
                if !parts[3].starts_with("$argon2id$") {
                    return Err(corrupt("argon2id row without PHC string"));
                }
                PasswordHash::Argon2id(parts[3].to_string())
            }
            Some(LEGACY_ALGO) if parts.len() == 6 => {
                let salt = crypto::unhex(parts[4]).ok_or_else(|| corrupt("bad salt hex"))?;
                let hash_vec = crypto::unhex(parts[5]).ok_or_else(|| corrupt("bad hash hex"))?;
                let hash: [u8; 32] = hash_vec
                    .try_into()
                    .map_err(|_| corrupt("bad hash length"))?;
                PasswordHash::LegacyPbkdf2 {
                    iterations: parts[3].parse().map_err(|_| corrupt("bad iterations"))?,
                    salt,
                    hash,
                }
            }
            _ => return Err(corrupt("unknown algorithm or field count")),
        };
        users.push(User {
            username: parts[0].to_string(),
            role: Role::parse(parts[1])?,
            password_hash,
        });
    }
    Ok(users)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vazi-auth-test-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn fast_store(dir: &Path) -> AuthStore {
        AuthStore::open_with_params(dir, 1000, Argon2Params::fast_for_tests()).unwrap()
    }

    #[test]
    fn create_verify_persist_roles_argon2id() {
        let dir = temp_dir("basic");
        let store = fast_store(&dir);
        assert!(store.is_empty());
        store
            .create_user("admin", "correct horse battery", Role::Admin)
            .unwrap();
        store
            .create_user("reader", "reader-password", Role::ReadOnly)
            .unwrap();
        assert_eq!(
            store.verify("admin", "correct horse battery").unwrap(),
            Role::Admin
        );
        assert_eq!(
            store.verify("reader", "reader-password").unwrap(),
            Role::ReadOnly
        );
        assert_eq!(
            store.verify("admin", "wrong-password").unwrap_err().code,
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(
            store.verify("nobody", "whatever123").unwrap_err().code,
            ErrorCode::AuthenticationFailed
        );
        // PHC Argon2id on disk, never plaintext; reopen preserves users.
        let text = std::fs::read_to_string(AuthStore::path_in(&dir)).unwrap();
        assert!(text.contains("\targon2id\t$argon2id$v=19$"), "{text}");
        assert!(!text.contains("correct horse"));
        assert!(!text.contains("pbkdf2"));
        let reopened = fast_store(&dir);
        assert_eq!(reopened.list().len(), 2);
        assert!(reopened.verify("admin", "correct horse battery").is_ok());
        // Short passwords rejected.
        assert!(store.create_user("x", "short", Role::Admin).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_pbkdf2_migrates_to_argon2id_on_login() {
        let dir = temp_dir("legacy");
        std::fs::create_dir_all(&dir).unwrap();
        // Hand-write a pre-Phase-B users file.
        let salt = vec![7u8; 16];
        let hash = crypto::pbkdf2_hmac_sha256(b"legacy-password", &salt, 1000);
        std::fs::write(
            AuthStore::path_in(&dir),
            format!(
                "# VAZI users v1 - do not edit by hand\noldadmin\tadmin\tpbkdf2-hmac-sha256\t1000\t{}\t{}\n",
                crypto::hex(&salt),
                crypto::hex(&hash)
            ),
        )
        .unwrap();
        let store = fast_store(&dir);
        // Wrong password: no migration.
        assert!(store.verify("oldadmin", "wrong-password").is_err());
        let text = std::fs::read_to_string(AuthStore::path_in(&dir)).unwrap();
        assert!(text.contains("pbkdf2-hmac-sha256"), "{text}");
        // Correct password: verifies and the row becomes Argon2id PHC.
        assert_eq!(
            store.verify("oldadmin", "legacy-password").unwrap(),
            Role::Admin
        );
        let text = std::fs::read_to_string(AuthStore::path_in(&dir)).unwrap();
        assert!(text.contains("\targon2id\t$argon2id$"), "{text}");
        assert!(!text.contains("pbkdf2"), "{text}");
        // Still verifies after migration + reopen.
        let reopened = fast_store(&dir);
        assert!(reopened.verify("oldadmin", "legacy-password").is_ok());
        assert!(reopened.verify("oldadmin", "wrong-password").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
