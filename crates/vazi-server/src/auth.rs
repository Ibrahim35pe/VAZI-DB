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
//!
//! Pre-authentication hardening (Argon2id is deliberately expensive,
//! so it must not be an unauthenticated CPU/memory amplifier):
//! - credential size caps are checked **before** any hashing;
//! - a bounded semaphore caps concurrent Argon2 operations
//!   (verify, dummy verify, rehash, create) — excess callers wait a
//!   bounded time, then get `RateLimited` instead of piling up;
//! - failed attempts are rate-limited per (user, source), per
//!   source, and per user over a fixed 60s window; a bucket at its
//!   cap is refused **before** hashing. Successful logins are not
//!   counted (HTTP Basic re-verifies on every request) and clear
//!   the (user, source) bucket;
//! - hashing never runs while the users lock (or any store lock)
//!   is held: the row is cloned under the lock, then verified.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_crypto::Argon2Params;
use vazi_protocol::crypto;
use vazi_protocol::Role;

/// Username cap, enforced at creation and before verification work.
pub const MAX_USERNAME_BYTES: usize = 64;
/// Password cap, enforced at creation and before verification work.
/// Generous for passphrases; bounds pre-auth hashing input.
pub const MAX_PASSWORD_BYTES: usize = 1024;
/// Default cap on concurrent Argon2 operations. At the OWASP
/// parameters each operation holds ~19 MiB, so 4 ≈ 76 MiB worst case.
pub const DEFAULT_AUTH_MAX_CONCURRENT: usize = 4;
/// Default failed attempts per (user, source) per minute before
/// further attempts are refused pre-hash. Per-source and per-user
/// caps are 3× this.
pub const DEFAULT_AUTH_FAILURE_LIMIT_PER_MINUTE: u32 = 10;
/// How long a caller waits for an Argon2 permit before `RateLimited`.
const ARGON2_PERMIT_WAIT: Duration = Duration::from_secs(10);

/// Tunable pre-authentication limits (server config
/// `auth_max_concurrent` / `auth_failure_limit_per_minute`).
#[derive(Debug, Clone, Copy)]
pub struct AuthLimits {
    /// Max concurrent Argon2 operations (>= 1).
    pub max_concurrent: usize,
    /// Failed attempts per (user, source) per 60s window;
    /// 0 disables failure rate limiting (not recommended).
    pub failure_limit_per_minute: u32,
}

impl Default for AuthLimits {
    fn default() -> Self {
        Self {
            max_concurrent: DEFAULT_AUTH_MAX_CONCURRENT,
            failure_limit_per_minute: DEFAULT_AUTH_FAILURE_LIMIT_PER_MINUTE,
        }
    }
}

/// Counting semaphore (std-only) with a bounded wait.
struct Semaphore {
    permits: Mutex<usize>,
    released: Condvar,
}

struct SemaphoreGuard<'a> {
    semaphore: &'a Semaphore,
}

impl Semaphore {
    fn new(permits: usize) -> Self {
        Self {
            permits: Mutex::new(permits.max(1)),
            released: Condvar::new(),
        }
    }

    /// Acquire a permit, waiting at most `wait`. `None` on timeout.
    fn acquire_timeout(&self, wait: Duration) -> Option<SemaphoreGuard<'_>> {
        let deadline = Instant::now() + wait;
        let mut permits = self.permits.lock().unwrap();
        loop {
            if *permits > 0 {
                *permits -= 1;
                return Some(SemaphoreGuard { semaphore: self });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let (guard, timeout) = self.released.wait_timeout(permits, remaining).unwrap();
            permits = guard;
            if timeout.timed_out() && *permits == 0 {
                return None;
            }
        }
    }
}

impl Drop for SemaphoreGuard<'_> {
    fn drop(&mut self) {
        *self.semaphore.permits.lock().unwrap() += 1;
        self.semaphore.released.notify_one();
    }
}

/// Fixed-window failed-attempt buckets: key -> (window_start_unix, count).
#[derive(Default)]
struct FailureLimiter {
    buckets: Mutex<HashMap<String, (u64, u32)>>,
}

impl FailureLimiter {
    fn window_now() -> u64 {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        now - (now % 60)
    }

    /// True when any of `keys` (with its cap) is at/over its cap in
    /// the current window.
    fn is_limited(&self, keys: &[(&str, u32)]) -> bool {
        let window = Self::window_now();
        let buckets = self.buckets.lock().unwrap();
        keys.iter().any(|(key, cap)| {
            *cap > 0
                && buckets
                    .get(*key)
                    .map(|(start, count)| *start == window && *count >= *cap)
                    .unwrap_or(false)
        })
    }

    fn record_failure(&self, keys: &[&str]) {
        let window = Self::window_now();
        let mut buckets = self.buckets.lock().unwrap();
        // Opportunistic cleanup so attacker-chosen keys cannot grow
        // the map without bound.
        if buckets.len() > 4096 {
            buckets.retain(|_, (start, _)| *start == window);
        }
        for key in keys {
            let entry = buckets.entry((*key).to_string()).or_insert((window, 0));
            if entry.0 != window {
                *entry = (window, 0);
            }
            entry.1 = entry.1.saturating_add(1);
        }
    }

    fn clear(&self, key: &str) {
        self.buckets.lock().unwrap().remove(key);
    }
}

/// Legacy PBKDF2 iteration default; only used to verify (and then
/// migrate) pre-Phase-B password hashes.
pub const DEFAULT_ITERATIONS: u32 = 210_000;
/// Hard cap on legacy PBKDF2 iterations, enforced when parsing the
/// users file and validating config: a crafted row claiming
/// billions of iterations must not turn one login into a
/// minutes-long derivation. ~16x the OWASP 600k recommendation.
pub const MAX_PBKDF2_ITERATIONS: u32 = 10_000_000;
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
    limits: AuthLimits,
    /// Bounds concurrent Argon2 work (see module docs).
    argon2_semaphore: Semaphore,
    failures: FailureLimiter,
    /// Argon2 operations actually executed (observability; tests use
    /// it to prove oversized/rate-limited inputs never reach hashing).
    argon2_ops: AtomicU64,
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
        Self::open_with_limits(
            data_dir,
            default_iterations,
            argon2_params,
            AuthLimits::default(),
        )
    }

    pub fn open_with_limits(
        data_dir: &Path,
        default_iterations: u32,
        argon2_params: Argon2Params,
        limits: AuthLimits,
    ) -> Result<AuthStore> {
        std::fs::create_dir_all(data_dir)?;
        // Checked migration, propagated: if a legacy users.evora
        // cannot be renamed, opening anyway would present an empty
        // user store beside the stranded legacy one (locking every
        // real user out / inviting a fresh admin), so startup must
        // fail loudly here rather than degrade silently. When no
        // legacy file exists this is a no-op and never blocks start.
        vazi_core::migrate_legacy_data_files_checked(data_dir)?;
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
            default_iterations: default_iterations.clamp(1, MAX_PBKDF2_ITERATIONS),
            argon2_params,
            dummy_phc,
            limits,
            argon2_semaphore: Semaphore::new(limits.max_concurrent),
            failures: FailureLimiter::default(),
            argon2_ops: AtomicU64::new(0),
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

    /// Current role of `username`, if the user still exists.
    /// Long-lived sessions revalidate against this so deleting a
    /// user (or changing its role) takes effect without waiting
    /// for the connection to drop.
    pub fn role_of(&self, username: &str) -> Option<Role> {
        self.reload_if_changed();
        self.users
            .lock()
            .unwrap()
            .iter()
            .find(|u| u.username == username)
            .map(|u| u.role)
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

    /// Acquire an Argon2 permit (bounded wait), or `RateLimited`.
    /// The guard must be held for the whole hashing operation and
    /// never while holding a store lock.
    fn argon2_permit(&self) -> Result<SemaphoreGuard<'_>> {
        self.argon2_semaphore
            .acquire_timeout(ARGON2_PERMIT_WAIT)
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RateLimited,
                    "too many concurrent authentication attempts; try again shortly",
                )
            })
    }

    /// Count of Argon2 operations executed by this store.
    pub fn argon2_ops(&self) -> u64 {
        self.argon2_ops.load(Ordering::Relaxed)
    }

    /// Create or replace a user (always Argon2id). Username: 1-64
    /// bytes, no whitespace/tab. Password: 8..=1024 bytes.
    pub fn create_user(&self, username: &str, password: &str, role: Role) -> Result<()> {
        self.reload_if_changed();
        if username.is_empty()
            || username.len() > MAX_USERNAME_BYTES
            || username.chars().any(|c| c.is_whitespace() || c == '\t')
        {
            return Err(VaziError::invalid(format!("invalid username {username:?}")));
        }
        if password.len() < 8 {
            return Err(VaziError::invalid("password must be at least 8 characters"));
        }
        if password.len() > MAX_PASSWORD_BYTES {
            return Err(VaziError::invalid(format!(
                "password must be at most {MAX_PASSWORD_BYTES} bytes"
            )));
        }
        // Hash outside the users lock, under the concurrency cap.
        let phc = {
            let _permit = self.argon2_permit()?;
            self.argon2_ops.fetch_add(1, Ordering::Relaxed);
            vazi_crypto::hash_password(password, self.argon2_params)?
        };
        let user = User {
            username: username.to_string(),
            role,
            password_hash: PasswordHash::Argon2id(phc),
        };
        let stamp = {
            let mut users = self.users.lock().unwrap();
            users.retain(|u| u.username != username);
            users.push(user);
            self.persist(&users)?
        };
        *self.loaded_stamp.lock().unwrap() = stamp;
        Ok(())
    }

    /// Delete a user by name. Returns false if no such user.
    pub fn delete_user(&self, username: &str) -> Result<bool> {
        self.reload_if_changed();
        let stamp = {
            let mut users = self.users.lock().unwrap();
            let before = users.len();
            users.retain(|u| u.username != username);
            if users.len() == before {
                return Ok(false);
            }
            self.persist(&users)?
        };
        *self.loaded_stamp.lock().unwrap() = stamp;
        Ok(true)
    }

    /// Verify credentials; returns the role. Unknown user and wrong
    /// password produce the same error and comparable work (a dummy
    /// Argon2id verify) to avoid username enumeration by timing.
    /// A successful login against a legacy PBKDF2 hash (or Argon2id
    /// parameters weaker than configured) transparently rehashes to
    /// current Argon2id parameters and persists.
    pub fn verify(&self, username: &str, password: &str) -> Result<Role> {
        self.verify_from(username, password, None)
    }

    /// [`verify`](Self::verify) with the caller's source (peer IP)
    /// for failure rate limiting. Oversized credentials and
    /// rate-limited buckets are refused before any hashing; hashing
    /// itself runs under the concurrency semaphore and never under
    /// a store lock.
    pub fn verify_from(
        &self,
        username: &str,
        password: &str,
        source: Option<&str>,
    ) -> Result<Role> {
        // Size caps first: no hashing, no user lookup, same generic
        // error as a wrong password (no enumeration signal).
        if username.len() > MAX_USERNAME_BYTES || password.len() > MAX_PASSWORD_BYTES {
            return Err(auth_failed());
        }
        let limit = self.limits.failure_limit_per_minute;
        let pair_key = format!("pair:{}\u{1f}{}", source.unwrap_or(""), username);
        let source_key = format!("src:{}", source.unwrap_or(""));
        let user_key = format!("user:{username}");
        if limit > 0
            && self.failures.is_limited(&[
                (&pair_key, limit),
                (&source_key, limit.saturating_mul(3)),
                (&user_key, limit.saturating_mul(3)),
            ])
        {
            return Err(VaziError::new(
                ErrorCode::RateLimited,
                "too many failed authentication attempts; try again in a minute",
            ));
        }
        let result = self.verify_inner(username, password);
        if limit > 0 {
            match &result {
                Ok(_) => self.failures.clear(&pair_key),
                Err(e) if e.code == ErrorCode::AuthenticationFailed => {
                    self.failures
                        .record_failure(&[&pair_key, &source_key, &user_key]);
                }
                Err(_) => {}
            }
        }
        result
    }

    fn verify_inner(&self, username: &str, password: &str) -> Result<Role> {
        self.reload_if_changed();
        // Clone the row under the lock; verify with no lock held.
        let found = {
            let users = self.users.lock().unwrap();
            users.iter().find(|u| u.username == username).cloned()
        };
        // One permit covers verify + dummy verify + rehash, so the
        // total concurrent Argon2 memory stays bounded.
        let _permit = self.argon2_permit()?;
        match found {
            Some(user) => {
                let (ok, needs_upgrade) = match &user.password_hash {
                    PasswordHash::Argon2id(phc) => {
                        self.argon2_ops.fetch_add(1, Ordering::Relaxed);
                        (
                            vazi_crypto::verify_password(password, phc)?,
                            vazi_crypto::needs_rehash(phc, self.argon2_params),
                        )
                    }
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
                    self.argon2_ops.fetch_add(1, Ordering::Relaxed);
                    match vazi_crypto::hash_password(password, self.argon2_params) {
                        Ok(phc) => {
                            let stamp = {
                                let mut users = self.users.lock().unwrap();
                                match users.iter_mut().find(|u| u.username == username) {
                                    Some(stored) => {
                                        stored.password_hash = PasswordHash::Argon2id(phc);
                                        match self.persist(&users) {
                                            Ok(stamp) => Some(stamp),
                                            Err(e) => {
                                                eprintln!(
                                                    "level=warn event=password_hash_migration_failed user={username} error=\"{e}\""
                                                );
                                                None
                                            }
                                        }
                                    }
                                    None => None,
                                }
                            };
                            if let Some(stamp) = stamp {
                                *self.loaded_stamp.lock().unwrap() = stamp;
                                eprintln!(
                                    "level=info event=password_hash_migrated user={username} algo=argon2id"
                                );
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
                // Dummy verify: same cost as a real one, under the
                // same semaphore, so unknown users neither enumerate
                // by timing nor bypass the concurrency cap.
                self.argon2_ops.fetch_add(1, Ordering::Relaxed);
                let _ = vazi_crypto::verify_password(password, &self.dummy_phc);
                Err(auth_failed())
            }
        }
    }

    /// Write the users file atomically; returns the new file stamp.
    /// Callers store it in `loaded_stamp` **after** releasing the
    /// users lock — taking `loaded_stamp` here (users -> stamp)
    /// would invert `reload_if_changed`'s order (stamp -> users)
    /// and could deadlock.
    fn persist(&self, users: &[User]) -> Result<Option<(std::time::SystemTime, u64)>> {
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
        Ok(file_stamp(&self.path))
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
        // Never echo the row: it carries the password hash (PHC /
        // salt+hash), and this error reaches startup logs.
        let corrupt = |what: &str| {
            VaziError::encoding(format!(
                "corrupt users file ({what}); row redacted ({} fields)",
                parts.len()
            ))
        };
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
                let iterations: u32 = parts[3].parse().map_err(|_| corrupt("bad iterations"))?;
                if iterations == 0 || iterations > MAX_PBKDF2_ITERATIONS {
                    return Err(corrupt("pbkdf2 iterations out of accepted range"));
                }
                if salt.is_empty() || salt.len() > 64 {
                    return Err(corrupt("bad salt length"));
                }
                PasswordHash::LegacyPbkdf2 {
                    iterations,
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
    fn legacy_users_evora_is_migrated_on_open() {
        // Checked legacy migration is wired into open: a pre-rename
        // users.evora must come back as users.vazi with its users,
        // not as an empty store beside the stranded legacy file.
        let dir = temp_dir("legacy-evora");
        let store = fast_store(&dir);
        store
            .create_user("admin", "correct horse battery", Role::Admin)
            .unwrap();
        drop(store);
        std::fs::rename(dir.join("users.vazi"), dir.join("users.evora")).unwrap();
        let reopened = fast_store(&dir);
        assert!(dir.join("users.vazi").exists());
        assert!(!dir.join("users.evora").exists());
        assert_eq!(
            reopened.verify("admin", "correct horse battery").unwrap(),
            Role::Admin
        );
        let _ = std::fs::remove_dir_all(&dir);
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

    fn limited_store(dir: &Path, max_concurrent: usize, failure_limit: u32) -> AuthStore {
        AuthStore::open_with_limits(
            dir,
            1000,
            Argon2Params::fast_for_tests(),
            AuthLimits {
                max_concurrent,
                failure_limit_per_minute: failure_limit,
            },
        )
        .unwrap()
    }

    #[test]
    fn oversized_credentials_rejected_before_argon2() {
        let dir = temp_dir("oversized");
        let store = limited_store(&dir, 2, 10);
        store
            .create_user("admin", "correct-password", Role::Admin)
            .unwrap();
        let ops = store.argon2_ops();
        // Oversized password / username: generic auth failure, and
        // provably zero Argon2 work (counter unchanged) — including
        // for a real username and for an unknown one (no dummy burn).
        let huge_password = "x".repeat(MAX_PASSWORD_BYTES + 1);
        assert_eq!(
            store.verify("admin", &huge_password).unwrap_err().code,
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(
            store.verify("nobody", &huge_password).unwrap_err().code,
            ErrorCode::AuthenticationFailed
        );
        let huge_user = "u".repeat(MAX_USERNAME_BYTES + 1);
        assert_eq!(
            store.verify(&huge_user, "whatever123").unwrap_err().code,
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(store.argon2_ops(), ops, "oversized input reached Argon2");
        // Creation enforces the same caps.
        assert!(store
            .create_user("big", &huge_password, Role::Admin)
            .is_err());
        assert_eq!(store.argon2_ops(), ops);
        // Boundary values still work.
        let max_password = "y".repeat(MAX_PASSWORD_BYTES);
        store
            .create_user("maxpw", &max_password, Role::ReadOnly)
            .unwrap();
        assert!(store.verify("maxpw", &max_password).is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_attempts_rate_limited_per_user_and_source() {
        let dir = temp_dir("ratelimit");
        let store = limited_store(&dir, 2, 3);
        store
            .create_user("admin", "correct-password", Role::Admin)
            .unwrap();
        // 3 failures from one source exhaust the (user, source) bucket.
        for _ in 0..3 {
            assert_eq!(
                store
                    .verify_from("admin", "wrong-password", Some("203.0.113.7"))
                    .unwrap_err()
                    .code,
                ErrorCode::AuthenticationFailed
            );
        }
        let ops = store.argon2_ops();
        // Even the correct password is now refused pre-hash from
        // that source (no Argon2 work spent).
        assert_eq!(
            store
                .verify_from("admin", "correct-password", Some("203.0.113.7"))
                .unwrap_err()
                .code,
            ErrorCode::RateLimited
        );
        assert_eq!(
            store.argon2_ops(),
            ops,
            "rate-limited attempt reached Argon2"
        );
        // The same user from another source is unaffected, and a
        // success there does not clear the attacker's bucket.
        assert!(store
            .verify_from("admin", "correct-password", Some("198.51.100.9"))
            .is_ok());
        assert_eq!(
            store
                .verify_from("admin", "correct-password", Some("203.0.113.7"))
                .unwrap_err()
                .code,
            ErrorCode::RateLimited
        );
        // Unknown users are limited too (dummy verify is not free):
        // 3 failures for a ghost, then RateLimited with no dummy burn.
        for _ in 0..3 {
            assert!(store
                .verify_from("ghost", "whatever123", Some("192.0.2.1"))
                .is_err());
        }
        let ops = store.argon2_ops();
        assert_eq!(
            store
                .verify_from("ghost", "whatever123", Some("192.0.2.1"))
                .unwrap_err()
                .code,
            ErrorCode::RateLimited
        );
        assert_eq!(store.argon2_ops(), ops);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn success_clears_pair_bucket_and_successes_are_not_counted() {
        let dir = temp_dir("ratelimit-clear");
        let store = limited_store(&dir, 2, 3);
        store
            .create_user("admin", "correct-password", Role::Admin)
            .unwrap();
        // Many successes (HTTP Basic re-verifies per request) never trip.
        for _ in 0..10 {
            assert!(store
                .verify_from("admin", "correct-password", Some("203.0.113.7"))
                .is_ok());
        }
        // 2 failures, a success (clears the pair bucket), 2 more
        // failures: still not limited.
        for _ in 0..2 {
            assert!(store
                .verify_from("admin", "wrong-password", Some("203.0.113.7"))
                .is_err());
        }
        assert!(store
            .verify_from("admin", "correct-password", Some("203.0.113.7"))
            .is_ok());
        for _ in 0..2 {
            assert_eq!(
                store
                    .verify_from("admin", "wrong-password", Some("203.0.113.7"))
                    .unwrap_err()
                    .code,
                ErrorCode::AuthenticationFailed
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn argon2_semaphore_bounds_concurrency_with_bounded_wait() {
        let semaphore = Semaphore::new(2);
        let first = semaphore
            .acquire_timeout(Duration::from_millis(10))
            .unwrap();
        let second = semaphore
            .acquire_timeout(Duration::from_millis(10))
            .unwrap();
        // Third caller times out instead of queueing without bound.
        let started = Instant::now();
        assert!(semaphore
            .acquire_timeout(Duration::from_millis(60))
            .is_none());
        assert!(started.elapsed() >= Duration::from_millis(50));
        // A released permit is immediately reusable.
        drop(first);
        let third = semaphore
            .acquire_timeout(Duration::from_millis(10))
            .unwrap();
        drop(second);
        drop(third);
        // Permits are fully restored (no leak on drop).
        let _a = semaphore
            .acquire_timeout(Duration::from_millis(10))
            .unwrap();
        let _b = semaphore
            .acquire_timeout(Duration::from_millis(10))
            .unwrap();
    }

    #[test]
    fn verify_works_with_single_argon2_permit_under_concurrency() {
        let dir = temp_dir("single-permit");
        let store = std::sync::Arc::new(limited_store(&dir, 1, 0));
        store
            .create_user("admin", "correct-password", Role::Admin)
            .unwrap();
        // 8 threads through 1 permit: all complete (bounded wait is
        // generous), none deadlock, dummy path included.
        let mut joins = Vec::new();
        for i in 0..8 {
            let store = store.clone();
            joins.push(std::thread::spawn(move || {
                if i % 2 == 0 {
                    store.verify("admin", "correct-password").is_ok()
                } else {
                    store.verify("ghost", "whatever123").is_err()
                }
            }));
        }
        for join in joins {
            assert!(join.join().unwrap());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_pbkdf2_iterations_capped_at_parse() {
        let salt = "00".repeat(16);
        let hash = "11".repeat(32);
        for iterations in ["0", "10000001", "4294967295"] {
            let text = format!("old\tadmin\tpbkdf2-hmac-sha256\t{iterations}\t{salt}\t{hash}\n");
            assert!(parse_users(&text).is_err(), "iterations={iterations}");
        }
        let ok = format!("old\tadmin\tpbkdf2-hmac-sha256\t210000\t{salt}\t{hash}\n");
        assert_eq!(parse_users(&ok).unwrap().len(), 1);
    }

    #[test]
    fn corrupt_users_row_error_never_echoes_the_hash() {
        let phc = "$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA";
        let err = parse_users(&format!("admin\tadmin\targon2id\t{phc}\textra\n")).unwrap_err();
        assert!(!err.message.contains(phc), "{}", err.message);
        assert!(!err.message.contains("aGFzaA"), "{}", err.message);
    }
}
