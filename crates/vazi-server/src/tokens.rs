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

pub struct TokenStore {
    path: PathBuf,
    tokens: Mutex<Vec<ApiToken>>,
    loaded_stamp: Mutex<Option<(std::time::SystemTime, u64)>>,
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
        vazi_core::migrate_legacy_data_files(data_dir);
        let path = Self::path_in(data_dir);
        let tokens = if path.exists() {
            parse_tokens(&std::fs::read_to_string(&path)?)?
        } else {
            Vec::new()
        };
        let stamp = file_stamp(&path);
        Ok(TokenStore {
            path,
            tokens: Mutex::new(tokens),
            loaded_stamp: Mutex::new(stamp),
        })
    }

    fn reload_if_changed(&self) {
        let stamp = file_stamp(&self.path);
        let mut loaded = self.loaded_stamp.lock().unwrap();
        if stamp != *loaded {
            if let Ok(text) = std::fs::read_to_string(&self.path) {
                if let Ok(tokens) = parse_tokens(&text) {
                    *self.tokens.lock().unwrap() = tokens;
                    *loaded = stamp;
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
        let random = crypto::try_random_bytes(32).ok_or_else(|| {
            VaziError::internal("OS RNG unavailable; refusing to mint an API token from a weak RNG")
        })?;
        let plaintext = format!("vazi_{}", crypto::hex(&random));
        let now = now_micros();
        let mut tokens = self.tokens.lock().unwrap();
        let id = tokens.iter().map(|t| t.id).max().unwrap_or(0) + 1;
        let token = ApiToken {
            id,
            name: name.to_string(),
            role,
            created_at_micros: now,
            expires_at_micros: match ttl_secs {
                Some(ttl) if ttl > 0 => now + (ttl as i64) * 1_000_000,
                _ => 0,
            },
            hash: crypto::sha256(plaintext.as_bytes()),
        };
        tokens.push(token.clone());
        self.persist(&tokens)?;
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
        let tokens = self.tokens.lock().unwrap();
        let mut found: Option<ApiToken> = None;
        for token in tokens.iter() {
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

    pub fn list(&self) -> Vec<ApiToken> {
        self.reload_if_changed();
        self.tokens.lock().unwrap().clone()
    }

    /// Revoke by numeric id or exact name. Returns the revoked token.
    pub fn revoke(&self, id_or_name: &str) -> Result<ApiToken> {
        self.reload_if_changed();
        let mut tokens = self.tokens.lock().unwrap();
        let position = tokens
            .iter()
            .position(|t| t.id.to_string() == id_or_name || t.name == id_or_name)
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RecordNotFound,
                    format!("no API token with id or name {id_or_name:?}"),
                )
            })?;
        let removed = tokens.remove(position);
        self.persist(&tokens)?;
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
        *self.loaded_stamp.lock().unwrap() = file_stamp(&self.path);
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
            return Err(VaziError::encoding(format!(
                "corrupt tokens file line: {line:?}"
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
}
