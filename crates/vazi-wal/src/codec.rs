//! Small self-contained LZ77 codec (no external crates), shared by
//! WAL frame compression and cold-tier segment compression in
//! `vazi-storage`.
//!
//! Token stream:
//! - `0x00 <varint len> <bytes>` — literal run
//! - `0x01 <varint offset> <varint len>` — copy `len` bytes from
//!   `offset` bytes back in the output (offset >= 1; overlapping
//!   copies are allowed, which also covers run-length encoding)
//!
//! Varints are unsigned LEB128. The compressor keeps one hash-table
//! candidate per 3-byte sequence (last position seen), which is fast
//! and deterministic; it is not a maximal-ratio compressor. Callers
//! must only store the compressed form when it is actually smaller
//! and must record the original length (and ideally a CRC) alongside,
//! because [`decompress`] validates against the expected length but a
//! same-length corruption is only caught by the caller's checksum.

use vazi_core::{Result, VaziError};

const TAG_LITERAL: u8 = 0;
const TAG_MATCH: u8 = 1;
const MIN_MATCH: usize = 4;
/// Matches further back than this are not emitted (bounds the
/// decoder's working set expectations and keeps varints small).
const MAX_OFFSET: usize = 1 << 20;
const HASH_BITS: u32 = 15;
const HASH_SIZE: usize = 1 << HASH_BITS;

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn read_varint(data: &[u8], pos: &mut usize) -> Result<u64> {
    let mut value: u64 = 0;
    let mut shift = 0u32;
    loop {
        let byte = *data
            .get(*pos)
            .ok_or_else(|| VaziError::encoding("compressed data: truncated varint"))?;
        *pos += 1;
        if shift >= 64 {
            return Err(VaziError::encoding("compressed data: varint overflow"));
        }
        value |= ((byte & 0x7f) as u64) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
    }
}

fn hash3(data: &[u8], pos: usize) -> usize {
    let v = (data[pos] as u32) << 16 | (data[pos + 1] as u32) << 8 | data[pos + 2] as u32;
    ((v.wrapping_mul(0x9e37_79b1)) >> (32 - HASH_BITS)) as usize
}

/// Compress `data`. The output may be larger than the input for
/// incompressible data; callers compare lengths and keep the raw
/// form when compression does not pay.
pub fn compress(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() / 2 + 16);
    if data.len() < MIN_MATCH + 3 {
        if !data.is_empty() {
            out.push(TAG_LITERAL);
            write_varint(&mut out, data.len() as u64);
            out.extend_from_slice(data);
        }
        return out;
    }
    // Last position for each 3-byte hash; u32::MAX = none. Inputs
    // above u32::MAX are not expected (WAL frames / segments are far
    // smaller); positions beyond that simply stop matching.
    let mut table = vec![u32::MAX; HASH_SIZE];
    let mut literal_start = 0usize;
    let mut pos = 0usize;
    let flush_literals = |out: &mut Vec<u8>, data: &[u8], start: usize, end: usize| {
        if end > start {
            out.push(TAG_LITERAL);
            write_varint(out, (end - start) as u64);
            out.extend_from_slice(&data[start..end]);
        }
    };
    while pos + MIN_MATCH <= data.len() {
        let h = hash3(data, pos);
        let candidate = table[h];
        table[h] = pos as u32;
        let mut matched = 0usize;
        if candidate != u32::MAX {
            let cand = candidate as usize;
            if cand < pos && pos - cand <= MAX_OFFSET {
                let max_len = data.len() - pos;
                while matched < max_len && data[cand + matched] == data[pos + matched] {
                    matched += 1;
                }
            }
        }
        if matched >= MIN_MATCH {
            flush_literals(&mut out, data, literal_start, pos);
            out.push(TAG_MATCH);
            write_varint(&mut out, (pos - candidate as usize) as u64);
            write_varint(&mut out, matched as u64);
            // Index a few positions inside the match so later matches
            // can anchor there without paying O(match) hash inserts.
            let end = pos + matched;
            let mut p = pos + 1;
            while p + 2 < end && p < pos + 8 {
                table[hash3(data, p)] = p as u32;
                p += 1;
            }
            pos = end;
            literal_start = pos;
        } else {
            pos += 1;
        }
    }
    flush_literals(&mut out, data, literal_start, data.len());
    out
}

/// Decompress `data`, expecting exactly `expected_len` output bytes.
/// Any structural problem (truncation, bad offset, length mismatch)
/// is an error, never a partial result.
pub fn decompress(data: &[u8], expected_len: usize) -> Result<Vec<u8>> {
    // Bounded initial capacity: `expected_len` comes from stored
    // metadata (WAL frame / cold manifest) and a small crafted
    // input must not force a huge up-front allocation. The output
    // still grows to exactly `expected_len` as tokens decode.
    let mut out: Vec<u8> = Vec::with_capacity(expected_len.min(64 * 1024));
    let mut pos = 0usize;
    while pos < data.len() {
        let tag = data[pos];
        pos += 1;
        match tag {
            TAG_LITERAL => {
                let len = read_varint(data, &mut pos)? as usize;
                if len > expected_len - out.len().min(expected_len)
                    || len > data.len() - pos.min(data.len())
                {
                    return Err(VaziError::encoding(
                        "compressed data: literal overruns expected length",
                    ));
                }
                out.extend_from_slice(&data[pos..pos + len]);
                pos += len;
            }
            TAG_MATCH => {
                let offset = read_varint(data, &mut pos)? as usize;
                let len = read_varint(data, &mut pos)? as usize;
                if offset == 0 || offset > out.len() {
                    return Err(VaziError::encoding(
                        "compressed data: match offset out of range",
                    ));
                }
                if len > expected_len - out.len().min(expected_len) {
                    return Err(VaziError::encoding(
                        "compressed data: match overruns expected length",
                    ));
                }
                let start = out.len() - offset;
                for i in 0..len {
                    let byte = out[start + i];
                    out.push(byte);
                }
            }
            other => {
                return Err(VaziError::encoding(format!(
                    "compressed data: unknown token tag {other}"
                )))
            }
        }
    }
    if out.len() != expected_len {
        return Err(VaziError::encoding(format!(
            "compressed data: decoded {} bytes, expected {expected_len}",
            out.len()
        )));
    }
    Ok(out)
}

/// Convenience for callers that store `original_len || payload`:
/// returns `(was_compressed, stored_bytes)` where stored bytes are
/// only the compressed form when it is strictly smaller.
pub fn compress_if_smaller(data: &[u8]) -> (bool, Vec<u8>) {
    if data.len() < 64 {
        return (false, data.to_vec());
    }
    let compressed = compress(data);
    if compressed.len() < data.len() {
        (true, compressed)
    } else {
        (false, data.to_vec())
    }
}

/// Deterministic byte-pattern helper shared by tests/benchmarks in
/// dependent crates: a tiny xorshift64* PRNG so synthetic datasets
/// are reproducible without external crates.
#[derive(Debug, Clone)]
pub struct XorShift64(pub u64);

impl XorShift64 {
    pub fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        })
    }
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    /// Uniform in [0, 1).
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// Approximately standard-normal via Box-Muller (one value; the
    /// spare is discarded for simplicity/determinism).
    pub fn next_gaussian(&mut self) -> f64 {
        let u1 = self.next_f64().max(1e-12);
        let u2 = self.next_f64();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(data: &[u8]) {
        let compressed = compress(data);
        let back = decompress(&compressed, data.len()).unwrap();
        assert_eq!(back, data);
    }

    #[test]
    fn roundtrip_various() {
        roundtrip(b"");
        roundtrip(b"a");
        roundtrip(b"hello hello hello hello world world world");
        roundtrip(&vec![0u8; 100_000]);
        roundtrip(&vec![b'x'; 999]);
        let mut rng = XorShift64::new(42);
        let random: Vec<u8> = (0..50_000).map(|_| rng.next_u64() as u8).collect();
        roundtrip(&random);
        // Text-like repetitive data compresses well.
        let text = "the quick brown fox jumps over the lazy dog. ".repeat(2000);
        let compressed = compress(text.as_bytes());
        assert!(
            compressed.len() * 4 < text.len(),
            "text {} -> {}",
            text.len(),
            compressed.len()
        );
        roundtrip(text.as_bytes());
        // Structured records (repeated keys, varying values).
        let mut recs = Vec::new();
        for i in 0..5000u32 {
            recs.extend_from_slice(
                format!("{{\"id\":{i},\"status\":\"active\",\"city\":\"cairo\"}}").as_bytes(),
            );
        }
        let compressed = compress(&recs);
        assert!(
            compressed.len() * 2 < recs.len(),
            "{} -> {}",
            recs.len(),
            compressed.len()
        );
        roundtrip(&recs);
    }

    #[test]
    fn corrupt_inputs_error() {
        assert!(decompress(&[9, 1, 2], 3).is_err());
        assert!(decompress(&[TAG_LITERAL, 10, b'a'], 10).is_err());
        assert!(decompress(&[TAG_MATCH, 1, 4], 4).is_err()); // offset into empty
        let good = compress(b"aaaaaaaaaaaaaaaaaaaa");
        assert!(decompress(&good, 19).is_err());
        assert!(decompress(&good[..good.len() - 1], 20).is_err());
    }

    #[test]
    fn compress_if_smaller_keeps_raw_when_not_paying() {
        let mut rng = XorShift64::new(7);
        let random: Vec<u8> = (0..4096).map(|_| (rng.next_u64() >> 32) as u8).collect();
        let (flag, stored) = compress_if_smaller(&random);
        assert!(!flag);
        assert_eq!(stored, random);
        let (flag, stored) = compress_if_smaller(&vec![7u8; 4096]);
        assert!(flag && stored.len() < 100);
    }
}
