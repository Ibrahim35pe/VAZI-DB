//! Vazi DB Phase B cryptography — vetted crates only, no hand-rolled
//! primitives (see docs/SECURITY.md "Dependencies"):
//!
//! - **Argon2id** password hashing via the RustCrypto `argon2` crate,
//!   stored as a PHC string (`$argon2id$v=19$m=...,t=...,p=...$salt$hash`).
//!   Default parameters are the OWASP recommendation (m=19 MiB, t=2, p=1).
//! - **Argon2id KDF** for deriving the at-rest / backup encryption key
//!   from an operator passphrase + per-database salt.
//! - **ChaCha20-Poly1305** AEAD via the RustCrypto `chacha20poly1305`
//!   crate: `seal`/`open` for pages and WAL frames (random 96-bit nonce
//!   prepended), and a chunked streaming format for backup files.
//!
//! Randomness comes from the OS (`/dev/urandom` on Unix). If the OS RNG
//! is unavailable every operation here fails closed — there is no
//! fallback PRNG for keys, salts or nonces.

use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::{Algorithm, Argon2, Params, Version};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use std::io::{Read, Write};
use vazi_core::{ErrorCode, Result, VaziError};
use zeroize::Zeroize;

/// Argon2id cost parameters. Defaults follow OWASP (2023) for password
/// hashing: 19 MiB memory, 2 iterations, 1 lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Argon2Params {
    pub m_kib: u32,
    pub t_cost: u32,
    pub p_lanes: u32,
}

impl Default for Argon2Params {
    fn default() -> Self {
        Self {
            m_kib: 19_456,
            t_cost: 2,
            p_lanes: 1,
        }
    }
}

/// Hard caps on Argon2 cost parameters, enforced both when hashing/
/// deriving and when *parsing* stored parameters (PHC strings and
/// encryption headers are attacker/corruption-controlled input: an
/// unbounded `m=` would make a single login or database open try to
/// allocate gigabytes). Generous vs. OWASP (m=19 MiB, t=2, p=1) and
/// RFC 9106 (m=64 MiB, t=3, p=4); the combined `m * t` bound caps
/// total memory passes so max-m/max-t cannot combine into a
/// multi-minute derivation.
pub const MAX_ARGON2_M_KIB: u32 = 256 * 1024;
pub const MAX_ARGON2_T_COST: u32 = 16;
pub const MAX_ARGON2_P_LANES: u32 = 16;
pub const MAX_ARGON2_M_TIMES_T_KIB: u64 = 512 * 1024;

impl Argon2Params {
    /// Reject parameters outside the hard caps above (and zero
    /// values, which Argon2 itself would reject less clearly).
    pub fn validate(self) -> Result<Self> {
        if self.m_kib == 0 || self.m_kib > MAX_ARGON2_M_KIB {
            return Err(VaziError::invalid(format!(
                "Argon2 m_kib {} out of range 1..={MAX_ARGON2_M_KIB}",
                self.m_kib
            )));
        }
        if self.t_cost == 0 || self.t_cost > MAX_ARGON2_T_COST {
            return Err(VaziError::invalid(format!(
                "Argon2 t_cost {} out of range 1..={MAX_ARGON2_T_COST}",
                self.t_cost
            )));
        }
        if self.p_lanes == 0 || self.p_lanes > MAX_ARGON2_P_LANES {
            return Err(VaziError::invalid(format!(
                "Argon2 p_lanes {} out of range 1..={MAX_ARGON2_P_LANES}",
                self.p_lanes
            )));
        }
        if u64::from(self.m_kib) * u64::from(self.t_cost) > MAX_ARGON2_M_TIMES_T_KIB {
            return Err(VaziError::invalid(format!(
                "Argon2 m_kib*t_cost {} exceeds cap {MAX_ARGON2_M_TIMES_T_KIB} KiB-passes",
                u64::from(self.m_kib) * u64::from(self.t_cost)
            )));
        }
        Ok(self)
    }

    /// Cheap parameters for tests only (never a production default).
    pub fn fast_for_tests() -> Self {
        Self {
            m_kib: 256,
            t_cost: 1,
            p_lanes: 1,
        }
    }

    fn to_params(self) -> Result<Params> {
        let this = self.validate()?;
        Params::new(this.m_kib, this.t_cost, this.p_lanes, Some(32))
            .map_err(|e| VaziError::invalid(format!("invalid Argon2 parameters: {e}")))
    }

    fn argon2(self) -> Result<Argon2<'static>> {
        Ok(Argon2::new(
            Algorithm::Argon2id,
            Version::V0x13,
            self.to_params()?,
        ))
    }
}

/// OS random bytes; fails closed when unavailable.
pub fn random_bytes(n: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; n];
    #[cfg(unix)]
    {
        let mut f = std::fs::File::open("/dev/urandom").map_err(|e| {
            VaziError::new(
                ErrorCode::Io,
                format!("OS RNG /dev/urandom unavailable ({e}); refusing to generate key material"),
            )
        })?;
        f.read_exact(&mut buf)?;
        Ok(buf)
    }
    #[cfg(not(unix))]
    {
        let _ = &mut buf;
        Err(VaziError::new(
            ErrorCode::Io,
            "OS RNG access is only implemented on Unix in this build; refusing to generate key material",
        ))
    }
}

/// Hash a password with Argon2id; returns the PHC string to store.
pub fn hash_password(password: &str, params: Argon2Params) -> Result<String> {
    let salt_bytes = random_bytes(16)?;
    let salt = SaltString::encode_b64(&salt_bytes)
        .map_err(|e| VaziError::internal(format!("salt encoding failed: {e}")))?;
    let hash = params
        .argon2()?
        .hash_password(password.as_bytes(), &salt)
        .map_err(|e| VaziError::internal(format!("Argon2id hashing failed: {e}")))?;
    Ok(hash.to_string())
}

/// Verify a password against a stored PHC string. Malformed PHC strings
/// are an error (corrupt store), a wrong password is `Ok(false)`.
pub fn verify_password(password: &str, phc: &str) -> Result<bool> {
    let parsed = PasswordHash::new(phc).map_err(|e| {
        VaziError::encoding(format!("corrupt Argon2id PHC string in users file: {e}"))
    })?;
    // Cap stored cost parameters BEFORE verifying: a crafted PHC
    // string must not turn one login attempt into a huge
    // allocation / long derivation (see MAX_ARGON2_*).
    let param = |name: &str| {
        parsed
            .params
            .get(name)
            .and_then(|v| v.decimal().ok())
            .unwrap_or(0)
    };
    Argon2Params {
        m_kib: param("m"),
        t_cost: param("t"),
        p_lanes: param("p"),
    }
    .validate()
    .map_err(|e| {
        VaziError::encoding(format!(
            "Argon2id PHC parameters out of accepted range in users file: {}",
            e.message
        ))
    })?;
    if parsed.algorithm.as_str() != "argon2id" {
        return Err(VaziError::encoding(format!(
            "unsupported password hash algorithm {:?} in users file (expected argon2id)",
            parsed.algorithm.as_str()
        )));
    }
    Ok(Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok())
}

/// True when the stored PHC parameters are weaker than `params` and the
/// hash should be upgraded on next successful login.
pub fn needs_rehash(phc: &str, params: Argon2Params) -> bool {
    let Ok(parsed) = PasswordHash::new(phc) else {
        return true;
    };
    let get = |name: &str| {
        parsed
            .params
            .get(name)
            .and_then(|v| v.decimal().ok())
            .unwrap_or(0)
    };
    get("m") < params.m_kib || get("t") < params.t_cost || get("p") < params.p_lanes
}

/// A 256-bit AEAD key. Zeroized on drop; never logged or serialized.
#[derive(Clone)]
pub struct AeadKey(pub [u8; 32]);

impl Drop for AeadKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl std::fmt::Debug for AeadKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AeadKey(<redacted>)")
    }
}

/// Derive the encryption key from an operator passphrase and a stored
/// per-database salt using Argon2id as a KDF (same cost parameters as
/// password hashing by default).
pub fn derive_key(passphrase: &str, salt: &[u8], params: Argon2Params) -> Result<AeadKey> {
    if passphrase.is_empty() {
        return Err(VaziError::invalid("encryption passphrase is empty"));
    }
    if salt.len() < 8 {
        return Err(VaziError::invalid("KDF salt must be at least 8 bytes"));
    }
    let mut key = [0u8; 32];
    params
        .argon2()?
        .hash_password_into(passphrase.as_bytes(), salt, &mut key)
        .map_err(|e| VaziError::internal(format!("Argon2id KDF failed: {e}")))?;
    Ok(AeadKey(key))
}

/// Parse a raw 64-hex-char key (operator-supplied key material, e.g.
/// from a KMS/secret manager via environment). Prefer passphrases.
pub fn key_from_hex(hex: &str) -> Result<AeadKey> {
    let hex = hex.trim();
    if hex.len() != 64 {
        return Err(VaziError::invalid(
            "raw encryption key must be 64 hex characters (32 bytes)",
        ));
    }
    let mut key = [0u8; 32];
    for (i, pair) in hex.as_bytes().chunks(2).enumerate() {
        let s = std::str::from_utf8(pair).unwrap_or("");
        key[i] = u8::from_str_radix(s, 16)
            .map_err(|_| VaziError::invalid("raw encryption key is not valid hex"))?;
    }
    Ok(AeadKey(key))
}

const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
/// Bytes `seal` adds to a plaintext (nonce + Poly1305 tag).
pub const SEAL_OVERHEAD: usize = NONCE_LEN + TAG_LEN;

fn cipher(key: &AeadKey) -> ChaCha20Poly1305 {
    ChaCha20Poly1305::new(Key::from_slice(&key.0))
}

/// Encrypt one blob: output is `nonce(12) || ciphertext || tag(16)`.
/// `aad` binds the ciphertext to its context (e.g. page id) so blobs
/// cannot be transplanted between locations undetected.
pub fn seal(key: &AeadKey, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    let nonce_bytes = random_bytes(NONCE_LEN)?;
    let nonce = Nonce::from_slice(&nonce_bytes);
    let ct = cipher(key)
        .encrypt(
            nonce,
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| VaziError::internal("ChaCha20-Poly1305 encryption failed"))?;
    let mut out = nonce_bytes;
    out.extend_from_slice(&ct);
    Ok(out)
}

/// Decrypt a `seal` blob. Wrong key, wrong AAD or any tampering fails
/// closed with an error — never partial plaintext.
pub fn open(key: &AeadKey, aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>> {
    if sealed.len() < SEAL_OVERHEAD {
        return Err(VaziError::corrupt(
            "encrypted blob too short (truncated or not encrypted)",
        ));
    }
    let (nonce_bytes, ct) = sealed.split_at(NONCE_LEN);
    cipher(key)
        .decrypt(Nonce::from_slice(nonce_bytes), Payload { msg: ct, aad })
        .map_err(|_| {
            VaziError::new(
                ErrorCode::AuthenticationFailed,
                "decryption failed: wrong key/passphrase or tampered ciphertext",
            )
        })
}

// ---------------------------------------------------------------------------
// Chunked streaming file format (encrypted backups).
// Header: magic "EVORAENC1" (legacy magic kept byte-identical
// after the EVORA -> Vazi rename so old encrypted databases open) | salt_len u8 | salt | chunk_size u32 LE
// Then frames: [sealed_len u32 LE][sealed chunk]; each chunk's AAD is
// header_bytes || chunk_index u64 LE, so reordering/truncation of the
// final frame is detected by the explicit end frame (empty plaintext
// chunk with AAD index = total chunks, written last).
// ---------------------------------------------------------------------------

pub const ENC_FILE_MAGIC: &[u8; 9] = b"EVORAENC1";
pub const ENC_CHUNK_SIZE: usize = 64 * 1024;

/// Encrypt a stream. `salt` is stored in the header so the reader can
/// re-derive the key from the passphrase; pass the key derived from it.
pub fn seal_stream<R: Read, W: Write>(
    key: &AeadKey,
    salt: &[u8],
    mut reader: R,
    mut writer: W,
) -> Result<u64> {
    // Same bounds derive_key enforces on the reading side: never
    // write a header whose salt the reader would reject (or whose
    // short salt would weaken the KDF).
    if !(8..=255).contains(&salt.len()) {
        return Err(VaziError::invalid(
            "salt for encrypted file header must be 8..=255 bytes",
        ));
    }
    let mut header = Vec::new();
    header.extend_from_slice(ENC_FILE_MAGIC);
    header.push(salt.len() as u8);
    header.extend_from_slice(salt);
    header.extend_from_slice(&(ENC_CHUNK_SIZE as u32).to_le_bytes());
    writer.write_all(&header)?;
    let mut written = header.len() as u64;
    let mut index: u64 = 0;
    let mut buf = vec![0u8; ENC_CHUNK_SIZE];
    loop {
        let mut filled = 0;
        while filled < ENC_CHUNK_SIZE {
            let n = reader.read(&mut buf[filled..])?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        let mut aad = header.clone();
        aad.extend_from_slice(&index.to_le_bytes());
        let sealed = seal(key, &aad, &buf[..filled])?;
        writer.write_all(&(sealed.len() as u32).to_le_bytes())?;
        writer.write_all(&sealed)?;
        written += 4 + sealed.len() as u64;
        index += 1;
        if filled < ENC_CHUNK_SIZE {
            break;
        }
    }
    writer.flush()?;
    Ok(written)
}

/// Read just the salt from an encrypted-file header (for KDF).
pub fn encrypted_file_salt<R: Read>(reader: &mut R) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut magic = [0u8; 9];
    reader
        .read_exact(&mut magic)
        .map_err(|_| VaziError::corrupt("file is too short to be an VAZI encrypted file"))?;
    if &magic != ENC_FILE_MAGIC {
        return Err(VaziError::corrupt(
            "file does not start with the VAZI encrypted-file magic (not an encrypted backup?)",
        ));
    }
    let mut len = [0u8; 1];
    reader.read_exact(&mut len)?;
    let mut salt = vec![0u8; len[0] as usize];
    reader.read_exact(&mut salt)?;
    let mut chunk = [0u8; 4];
    reader.read_exact(&mut chunk)?;
    let mut header = Vec::new();
    header.extend_from_slice(&magic);
    header.push(len[0]);
    header.extend_from_slice(&salt);
    header.extend_from_slice(&chunk);
    Ok((salt, header))
}

/// Decrypt a stream written by `seal_stream` (header already consumed
/// via `encrypted_file_salt`, which returns it for AAD reconstruction).
pub fn open_stream<R: Read, W: Write>(
    key: &AeadKey,
    header: &[u8],
    mut reader: R,
    mut writer: W,
) -> Result<u64> {
    let mut index: u64 = 0;
    let mut written = 0u64;
    loop {
        let mut len_buf = [0u8; 4];
        match reader.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(VaziError::corrupt(
                    "encrypted file is truncated (missing final chunk)",
                ));
            }
            Err(e) => return Err(e.into()),
        }
        let sealed_len = u32::from_le_bytes(len_buf) as usize;
        if !(SEAL_OVERHEAD..=ENC_CHUNK_SIZE + SEAL_OVERHEAD).contains(&sealed_len) {
            return Err(VaziError::corrupt(format!(
                "encrypted chunk length {sealed_len} out of range (corrupt file)"
            )));
        }
        let mut sealed = vec![0u8; sealed_len];
        reader.read_exact(&mut sealed)?;
        let mut aad = header.to_vec();
        aad.extend_from_slice(&index.to_le_bytes());
        let plain = open(key, &aad, &sealed)?;
        let last = plain.len() < ENC_CHUNK_SIZE;
        writer.write_all(&plain)?;
        written += plain.len() as u64;
        index += 1;
        if last {
            break;
        }
    }
    writer.flush()?;
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn argon2id_phc_roundtrip_and_wrong_password() {
        let params = Argon2Params::fast_for_tests();
        let phc = hash_password("correct horse battery", params).unwrap();
        assert!(phc.starts_with("$argon2id$v=19$m=256,t=1,p=1$"), "{phc}");
        assert!(verify_password("correct horse battery", &phc).unwrap());
        assert!(!verify_password("wrong password", &phc).unwrap());
        // Same password, different salt -> different PHC.
        let phc2 = hash_password("correct horse battery", params).unwrap();
        assert_ne!(phc, phc2);
        assert!(needs_rehash(&phc, Argon2Params::default()));
        assert!(!needs_rehash(&phc, params));
        assert!(verify_password("x", "not-a-phc").is_err());
    }

    #[test]
    fn aead_roundtrip_tamper_wrong_key_wrong_aad() {
        let key = derive_key(
            "passphrase-123",
            b"0123456789abcdef",
            Argon2Params::fast_for_tests(),
        )
        .unwrap();
        let sealed = seal(&key, b"page:7", b"secret row data").unwrap();
        assert_eq!(open(&key, b"page:7", &sealed).unwrap(), b"secret row data");
        // Tamper one ciphertext byte.
        let mut bad = sealed.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        assert!(open(&key, b"page:7", &bad).is_err());
        // Wrong AAD (transplant to another page) fails.
        assert!(open(&key, b"page:8", &sealed).is_err());
        // Wrong key fails closed.
        let other = derive_key(
            "passphrase-124",
            b"0123456789abcdef",
            Argon2Params::fast_for_tests(),
        )
        .unwrap();
        assert!(open(&other, b"page:7", &sealed).is_err());
        // KDF is deterministic for same passphrase+salt, differs by salt.
        let again = derive_key(
            "passphrase-123",
            b"0123456789abcdef",
            Argon2Params::fast_for_tests(),
        )
        .unwrap();
        assert_eq!(
            open(&again, b"page:7", &sealed).unwrap(),
            b"secret row data"
        );
        let diff_salt = derive_key(
            "passphrase-123",
            b"fedcba9876543210",
            Argon2Params::fast_for_tests(),
        )
        .unwrap();
        assert!(open(&diff_salt, b"page:7", &sealed).is_err());
    }

    #[test]
    fn chunked_stream_roundtrip_and_truncation() {
        let salt = b"salt-salt-salt-1";
        let key = derive_key("backup-pass", salt, Argon2Params::fast_for_tests()).unwrap();
        let plain: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        let mut sealed = Vec::new();
        seal_stream(&key, salt, &plain[..], &mut sealed).unwrap();
        assert!(!sealed.windows(32).any(|w| w == &plain[1000..1032]));
        let mut cursor = std::io::Cursor::new(sealed.clone());
        let (read_salt, header) = encrypted_file_salt(&mut cursor).unwrap();
        assert_eq!(read_salt, salt);
        let mut out = Vec::new();
        open_stream(&key, &header, cursor, &mut out).unwrap();
        assert_eq!(out, plain);
        // Truncated file is rejected, not silently short.
        let truncated = &sealed[..sealed.len() - 10];
        let mut cursor = std::io::Cursor::new(truncated.to_vec());
        let (_, header) = encrypted_file_salt(&mut cursor).unwrap();
        let mut out = Vec::new();
        assert!(open_stream(&key, &header, cursor, &mut out).is_err());
        // Empty plaintext round-trips.
        let mut sealed = Vec::new();
        seal_stream(&key, salt, &[][..], &mut sealed).unwrap();
        let mut cursor = std::io::Cursor::new(sealed);
        let (_, header) = encrypted_file_salt(&mut cursor).unwrap();
        let mut out = Vec::new();
        open_stream(&key, &header, cursor, &mut out).unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn argon2_params_capped_on_hash_and_phc_parse() {
        // Hashing/deriving with absurd parameters fails fast.
        for params in [
            Argon2Params {
                m_kib: u32::MAX,
                t_cost: 2,
                p_lanes: 1,
            },
            Argon2Params {
                m_kib: 19_456,
                t_cost: u32::MAX,
                p_lanes: 1,
            },
            Argon2Params {
                m_kib: 19_456,
                t_cost: 2,
                p_lanes: u32::MAX,
            },
            Argon2Params {
                m_kib: 0,
                t_cost: 2,
                p_lanes: 1,
            },
            // Individually in range, combined m*t over the cap.
            Argon2Params {
                m_kib: MAX_ARGON2_M_KIB,
                t_cost: MAX_ARGON2_T_COST,
                p_lanes: 1,
            },
        ] {
            assert!(params.validate().is_err(), "{params:?}");
            assert!(hash_password("pw", params).is_err(), "{params:?}");
            assert!(
                derive_key("pw", b"0123456789abcdef", params).is_err(),
                "{params:?}"
            );
        }
        assert!(Argon2Params::default().validate().is_ok());
        // A stored PHC string claiming huge memory is rejected at
        // parse/verify time without attempting the derivation.
        let phc = hash_password("pw", Argon2Params::fast_for_tests()).unwrap();
        let evil = phc.replace("m=256", "m=4294967295");
        assert!(verify_password("pw", &evil).is_err());
        let evil_t = phc.replace("t=1", "t=4294967295");
        assert!(verify_password("pw", &evil_t).is_err());
    }
}
