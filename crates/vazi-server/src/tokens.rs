//! API tokens (Phase 9): Bearer tokens for HTTP/WebSocket auth.
//!
//! A token is `vazi_` + 64 hex chars (32 OS-random bytes), shown to
//! the creator exactly once. Only its SHA-256 hash is stored, in
//! `<data_dir>/tokens.vazi` (atomic tmp+rename, 0600 on Unix), with
//! name, role, creation and expiry. Verification hashes the presented
//! token and constant-time-compares against every stored hash.
//! Expired tokens are rejected (and can be revoked by id or name).

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::crypto;
use vazi_protocol::Role;

#[derive(Debug, Clone)]
pub struct ApiToken {
    pub id: u64,
    pub name: String,
    pub role: Role,
    pub created_at_micros: i64,
    /// 0 = never expires.
    pub expires_at_micros: i64,
    hash: [u8; 32],
}

impl ApiToken {
    pub fn is_expired(&self, now_micros: i64) -> bool {
        self.expires_at_micros > 0 && self.expires_at_micros <= now_micros
    }
}

/// Tokens and the on-disk stamp they were loaded from live behind
/// ONE mutex. They used to be two mutexes taken in opposite orders
/// (reload: stamp -> tokens; create/revoke via persist: tokens ->
/// stamp), which is a classic lock-ordering deadlock under
/// concurrent create/verify traffic when the file changed on disk.
struct TokenState {
    tokens: Vec<ApiToken>,
    loaded_stamp: Option<(std::time::SystemTime, u64)>,
}

pub struct TokenStore {
    path: PathBuf,
    state: Mutex<TokenState>,
}

pub fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

impl TokenStore {
    pub fn path_in(data_dir: &Path) -> PathBuf {
        data_dir.join("tokens.vazi")
    }

    pub fn open(data_dir: &Path) -> Result<TokenStore> {
        std::fs::create_dir_all(data_dir)?;
        // Checked migration, propagated: if a legacy tokens.evora
        // cannot be renamed, opening anyway would present an empty
        // token store beside the stranded legacy one (every issued
        // token suddenly invalid), so startup must fail loudly
        // here rather than degrade silently. When no legacy file
        // exists this is a no-op and never blocks start.
        vazi_core::migrate_legacy_data_files_checked(data_dir)?;
        let path = Self::path_in(data_dir);
        let tokens = if path.exists() {
            parse_tokens(&std::fs::read_to_string(&path)?)?
        } else {
            Vec::new()
        };
        let stamp = file_stamp(&path);
        Ok(TokenStore {
            path,
            state: Mutex::new(TokenState {
                tokens,
                loaded_stamp: stamp,
            }),
        })
    }

    fn reload_if_changed(&self) {
        let stamp = file_stamp(&self.path);
        let mut state = self.state.lock().unwrap();
        if stamp != state.loaded_stamp {
            if let Ok(text) = std::fs::read_to_string(&self.path) {
                if let Ok(tokens) = parse_tokens(&text) {
                    state.tokens = tokens;
                    state.loaded_stamp = stamp;
                }
            }
        }
    }

    /// Create a token; returns (record, plaintext shown once).
    /// `ttl_secs` None/0 = never expires.
    pub fn create(
        &self,
        name: &str,
        role: Role,
        ttl_secs: Option<u64>,
    ) -> Result<(ApiToken, String)> {
        self.reload_if_changed();
        if name.is_empty()
            || name.len() > 64
            || name.chars().any(|c| c.is_whitespace() || c == '\t')
        {
            return Err(VaziError::invalid(format!(
                "invalid token name {name:?} (1-64 chars, no whitespace)"
            )));
        }
        // Checked expiry arithmetic: an absurd ttl must be a clean
        // error, never a debug panic / release wrap into a token
        // that is already expired (or effectively immortal).
        let now = now_micros();
        let expires_at_micros = match ttl_secs {
            Some(ttl) if ttl > 0 => i64::try_from(ttl)
                .ok()
                .and_then(|ttl| ttl.checked_mul(1_000_000))
                .and_then(|micros| now.checked_add(micros))
                .ok_or_else(|| VaziError::invalid(format!("ttl_secs {ttl} is too large")))?,
            _ => 0,
        };
        let random = crypto::try_random_bytes(32).ok_or_else(|| {
            VaziError::internal("OS RNG unavailable; refusing to mint an API token from a weak RNG")
        })?;
        let plaintext = format!("vazi_{}", crypto::hex(&random));
        let mut state = self.state.lock().unwrap();
        // Token names are identities: database-access grants, REST
        // transaction ownership, rate-limit buckets and audit
        // records all key on the name. Two live tokens sharing a
        // name (possibly with different roles) would alias those
        // checks, so names must be unique among live tokens.
        if state.tokens.iter().any(|t| t.name == name) {
            return Err(VaziError::invalid(format!(
                "an API token named {name:?} already exists; revoke it first or choose another name"
            )));
        }
        let id = state.tokens.iter().map(|t| t.id).max().unwrap_or(0) + 1;
        let token = ApiToken {
            id,
            name: name.to_string(),
            role,
            created_at_micros: now,
            expires_at_micros,
            hash: crypto::sha256(plaintext.as_bytes()),
        };
        // Persist the candidate list first; only commit it to memory
        // on success, so a failed write cannot leave a live token
        // that was never stored (or lose a revoked one).
        let mut next = state.tokens.clone();
        next.push(token.clone());
        self.persist(&next)?;
        state.tokens = next;
        state.loaded_stamp = file_stamp(&self.path);
        Ok((token, plaintext))
    }

    /// Verify a presented Bearer token. Unknown and expired tokens
    /// produce the same error.
    pub fn verify(&self, presented: &str) -> Result<ApiToken> {
        // Real tokens are 69 chars; refuse oversized input before
        // hashing/comparison work.
        if presented.len() > 256 {
            return Err(VaziError::new(
                ErrorCode::AuthenticationFailed,
                "invalid or expired API token",
            ));
        }
        self.reload_if_changed();
        let hash = crypto::sha256(presented.as_bytes());
        let now = now_micros();
        let state = self.state.lock().unwrap();
        let mut found: Option<ApiToken> = None;
        for token in state.tokens.iter() {
            if crypto::ct_eq(&hash, &token.hash) {
                found = Some(token.clone());
            }
        }
        match found {
            Some(token) if !token.is_expired(now) => Ok(token),
            _ => Err(VaziError::new(
                ErrorCode::AuthenticationFailed,
                "invalid or expired API token",
            )),
        }
    }

    /// True when a live (unexpired) token with exactly this name
    /// and role still exists. Long-lived sessions revalidate
    /// against this so revoking a token (or letting it expire)
    /// takes effect without waiting for the connection to drop.
    /// The plaintext is not needed: name+role is the identity the
    /// session was authenticated as, and names are unique.
    pub fn identity_still_valid(&self, name: &str, role: Role) -> bool {
        self.reload_if_changed();
        let now = now_micros();
        self.state
            .lock()
            .unwrap()
            .tokens
            .iter()
            .any(|t| t.name == name && t.role == role && !t.is_expired(now))
    }

    pub fn list(&self) -> Vec<ApiToken> {
        self.reload_if_changed();
        self.state.lock().unwrap().tokens.clone()
    }

    /// Revoke by numeric id or exact name. Returns the revoked token.
    pub fn revoke(&self, id_or_name: &str) -> Result<ApiToken> {
        self.reload_if_changed();
        let mut state = self.state.lock().unwrap();
        let position = state
            .tokens
            .iter()
            .position(|t| t.id.to_string() == id_or_name || t.name == id_or_name)
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RecordNotFound,
                    format!("no API token with id or name {id_or_name:?}"),
                )
            })?;
        let mut next = state.tokens.clone();
        let removed = next.remove(position);
        self.persist(&next)?;
        state.tokens = next;
        state.loaded_stamp = file_stamp(&self.path);
        Ok(removed)
    }

    fn persist(&self, tokens: &[ApiToken]) -> Result<()> {
        let mut text = String::from("# VAZI api tokens v1 - hashes only, do not edit by hand\n");
        for t in tokens {
            text.push_str(&format!(
                "{}\t{}\t{}\t{}\t{}\t{}\n",
                t.id,
                t.name,
                t.role.as_str(),
                t.created_at_micros,
                t.expires_at_micros,
                crypto::hex(&t.hash)
            ));
        }
        let tmp = self.path.with_extension("vazi.tmp");
        std::fs::write(&tmp, text)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp, &self.path)?;
        // The caller holds the state lock and refreshes the stamp
        // itself; persist must never take a second lock (that was
        // half of the old lock-ordering deadlock).
        Ok(())
    }
}

fn file_stamp(path: &Path) -> Option<(std::time::SystemTime, u64)> {
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.modified().ok()?, meta.len()))
}

fn parse_tokens(text: &str) -> Result<Vec<ApiToken>> {
    let mut tokens = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() != 6 {
            // Never echo the row: it carries the token hash, and
            // this error reaches startup logs.
            return Err(VaziError::encoding(format!(
                "corrupt tokens file line ({} fields, expected 6); row redacted",
                parts.len()
            )));
        }
        let hash_vec =
            crypto::unhex(parts[5]).ok_or_else(|| VaziError::encoding("corrupt token hash"))?;
        let hash: [u8; 32] = hash_vec
            .try_into()
            .map_err(|_| VaziError::encoding("corrupt token hash length"))?;
        tokens.push(ApiToken {
            id: parts[0]
                .parse()
                .map_err(|_| VaziError::encoding("corrupt token id"))?,
            name: parts[1].to_string(),
            role: Role::parse(parts[2])?,
            created_at_micros: parts[3]
                .parse()
                .map_err(|_| VaziError::encoding("corrupt token created_at"))?,
            expires_at_micros: parts[4]
                .parse()
                .map_err(|_| VaziError::encoding("corrupt token expires_at"))?,
            hash,
        });
    }
    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_tokens_evora_is_migrated_on_open() {
        // Checked legacy migration is wired into open: a pre-rename
        // tokens.evora must come back as tokens.vazi with its
        // tokens, not as an empty store beside the stranded file.
        let dir =
            std::env::temp_dir().join(format!("vazi-tokens-legacy-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = TokenStore::open(&dir).unwrap();
        let (_, plaintext) = store.create("ci", Role::ReadWrite, None).unwrap();
        drop(store);
        std::fs::rename(dir.join("tokens.vazi"), dir.join("tokens.evora")).unwrap();
        let reopened = TokenStore::open(&dir).unwrap();
        assert!(dir.join("tokens.vazi").exists());
        assert!(!dir.join("tokens.evora").exists());
        assert_eq!(reopened.verify(&plaintext).unwrap().role, Role::ReadWrite);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn create_verify_expire_revoke() {
        let dir = std::env::temp_dir().join(format!("vazi-tokens-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = TokenStore::open(&dir).unwrap();
        let (record, plaintext) = store.create("ci", Role::ReadWrite, None).unwrap();
        assert!(plaintext.starts_with("vazi_"));
        assert_eq!(store.verify(&plaintext).unwrap().role, Role::ReadWrite);
        assert!(store.verify("vazi_deadbeef").is_err());
        // Plaintext never on disk; reopen preserves.
        let text = std::fs::read_to_string(TokenStore::path_in(&dir)).unwrap();
        assert!(!text.contains(&plaintext));
        let reopened = TokenStore::open(&dir).unwrap();
        assert_eq!(reopened.list().len(), 1);
        assert!(reopened.verify(&plaintext).is_ok());
        // Already-expired token is rejected.
        let (_, short) = store.create("short", Role::ReadOnly, Some(0)).unwrap();
        // ttl 0 = never; force expiry via a 1-microsecond-old record:
        assert!(store.verify(&short).is_ok());
        let expired = ApiToken {
            expires_at_micros: now_micros() - 1,
            ..record.clone()
        };
        assert!(expired.is_expired(now_micros()));
        // Revoke by name, then verification fails.
        store.revoke("ci").unwrap();
        assert!(store.verify(&plaintext).is_err());
        assert!(store.revoke("ci").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn absurd_ttl_is_a_clean_error_not_overflow() {
        let dir = std::env::temp_dir().join(format!("vazi-tokens-ttl-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = TokenStore::open(&dir).unwrap();
        // u64::MAX seconds, and a value that fits i64 but overflows
        // when scaled to micros: both must error, mint nothing.
        assert!(store
            .create("huge", Role::ReadOnly, Some(u64::MAX))
            .is_err());
        assert!(store
            .create(
                "huge2",
                Role::ReadOnly,
                Some((i64::MAX / 1_000_000 + 1) as u64)
            )
            .is_err());
        assert!(store.list().is_empty());
        // A large-but-representable ttl still works (~31 years).
        let (record, _) = store
            .create("long", Role::ReadOnly, Some(1_000_000_000))
            .unwrap();
        assert!(record.expires_at_micros > record.created_at_micros);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_create_verify_reload_does_not_deadlock() {
        // Regression for the stamp->tokens vs tokens->stamp lock
        // ordering: hammer create/verify/list from many threads
        // while the file keeps changing (each create rewrites it,
        // so reload_if_changed keeps firing). Completion of every
        // thread is the assertion; a deadlock hangs the test.
        let dir =
            std::env::temp_dir().join(format!("vazi-tokens-race-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = std::sync::Arc::new(TokenStore::open(&dir).unwrap());
        let (_, seed) = store.create("seed", Role::ReadWrite, None).unwrap();
        let mut handles = Vec::new();
        for t in 0..8 {
            let store = std::sync::Arc::clone(&store);
            let seed = seed.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..40 {
                    let name = format!("t{t}-{i}");
                    let (_, plain) = store.create(&name, Role::ReadOnly, None).unwrap();
                    store.verify(&plain).unwrap();
                    store.verify(&seed).unwrap();
                    let _ = store.list();
                    if i % 3 == 0 {
                        store.revoke(&name).unwrap();
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(store.verify(&seed).is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_token_names_rejected_and_corrupt_row_redacted() {
        let dir = std::env::temp_dir().join(format!("vazi-tokens-dup-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = TokenStore::open(&dir).unwrap();
        let (_, plain) = store.create("ci", Role::Admin, None).unwrap();
        // Same name, lower role: must not alias the admin identity.
        assert!(store.create("ci", Role::ReadOnly, None).is_err());
        assert_eq!(store.list().len(), 1);
        assert!(store.identity_still_valid("ci", Role::Admin));
        assert!(!store.identity_still_valid("ci", Role::ReadOnly));
        store.revoke("ci").unwrap();
        assert!(!store.identity_still_valid("ci", Role::Admin));
        assert!(store.verify(&plain).is_err());
        // After revocation the name is free again.
        assert!(store.create("ci", Role::ReadOnly, None).is_ok());
        // Corrupt-row errors never echo the stored hash.
        let hash = "ab".repeat(32);
        let err = parse_tokens(&format!("1\tci\tadmin\t0\t0\t{hash}\textra\n")).unwrap_err();
        assert!(!err.message.contains(&hash), "{}", err.message);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
