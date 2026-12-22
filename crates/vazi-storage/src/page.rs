//! Slotted pages, 8192 bytes (Phase 1).
//!
//! Header (64 bytes): magic "EVPG" | page_id u64 | type u8 | version u8 |
//! reserved u16 | lsn u64 | crc32 u32 | slot_count u16 | data_start u16 |
//! reserved 32 bytes. Slot directory grows down from offset 64 (8 bytes per
//! slot: offset u16, len u16, state u8, pad 3); record bytes grow up from
//! the end of the page. Checksum covers the whole page with the checksum
//! field zeroed, so any single-byte corruption is detected on read.

use vazi_core::{crc32, PageId, Result, VaziError, FORMAT_VERSION, PAGE_SIZE};

pub const HEADER_SIZE: usize = 64;
pub const SLOT_SIZE: usize = 8;
const MAGIC: &[u8; 4] = b"EVPG";
const CHECKSUM_OFFSET: usize = 24;

/// Dual-meta (superblock) marker, stored at offset 112 in a Meta
/// page image. Meta pages written before dual-meta existed have
/// zeros there (and a zero meta sequence / alt-page pointer), which
/// is how a legacy single-meta database is recognised and upgraded
/// in place. The whole-page CRC32 covers the marker, the sequence
/// and the alt-page pointer, so a torn or corrupted copy fails
/// verification instead of being trusted.
pub const DUAL_META_MARKER: &[u8; 8] = b"VAZMETA2";
pub const DUAL_META_MARKER_OFFSET: usize = 112;

pub fn has_dual_meta_marker(page: &[u8]) -> bool {
    page.len() >= DUAL_META_MARKER_OFFSET + 8
        && &page[DUAL_META_MARKER_OFFSET..DUAL_META_MARKER_OFFSET + 8] == DUAL_META_MARKER
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageType {
    Meta = 0,
    Heap = 1,
    Index = 2, // on-disk B+Tree index pages (Phase A)
    Free = 3,
    Overflow = 4, // overflow chain pages for records > one page (Phase A)
}

impl PageType {
    fn from_u8(v: u8) -> Result<Self> {
        Ok(match v {
            0 => PageType::Meta,
            1 => PageType::Heap,
            2 => PageType::Index,
            3 => PageType::Free,
            4 => PageType::Overflow,
            other => return Err(VaziError::corrupt(format!("unknown page type {other}"))),
        })
    }
}

/// A fresh, empty page image (checksum finalized on write).
pub fn new_page(id: PageId, page_type: PageType) -> Vec<u8> {
    let mut page = vec![0u8; PAGE_SIZE];
    page[0..4].copy_from_slice(MAGIC);
    page[4..12].copy_from_slice(&id.0.to_le_bytes());
    page[12] = page_type as u8;
    page[13] = FORMAT_VERSION;
    page[30..32].copy_from_slice(&(PAGE_SIZE as u16).to_le_bytes());
    page
}

pub fn is_zero_page(page: &[u8]) -> bool {
    page.iter().all(|&b| b == 0)
}

pub fn page_id(page: &[u8]) -> PageId {
    PageId(u64::from_le_bytes(page[4..12].try_into().unwrap()))
}

pub fn page_type(page: &[u8]) -> Result<PageType> {
    PageType::from_u8(page[12])
}

/// Heap/overflow generation (vacuum compaction generations; header
/// reserved bytes 32..40). Pages from an older generation are dead.
pub fn page_generation(page: &[u8]) -> u64 {
    u64::from_le_bytes(page[32..40].try_into().unwrap())
}
pub fn set_page_generation(page: &mut [u8], gen: u64) {
    page[32..40].copy_from_slice(&gen.to_le_bytes());
}

pub fn page_lsn(page: &[u8]) -> u64 {
    u64::from_le_bytes(page[16..24].try_into().unwrap())
}

pub fn set_page_lsn(page: &mut [u8], lsn: u64) {
    page[16..24].copy_from_slice(&lsn.to_le_bytes());
}

fn slot_count(page: &[u8]) -> usize {
    u16::from_le_bytes(page[28..30].try_into().unwrap()) as usize
}

fn data_start(page: &[u8]) -> usize {
    u16::from_le_bytes(page[30..32].try_into().unwrap()) as usize
}

fn set_slot_count(page: &mut [u8], n: usize) {
    page[28..30].copy_from_slice(&(n as u16).to_le_bytes());
}

fn set_data_start(page: &mut [u8], v: usize) {
    page[30..32].copy_from_slice(&(v as u16).to_le_bytes());
}

/// Bytes available for a new record payload (accounting for a new slot
/// unless a dead slot can be reused).
pub fn free_space(page: &[u8]) -> usize {
    let dir_end = HEADER_SIZE + slot_count(page) * SLOT_SIZE;
    data_start(page).saturating_sub(dir_end)
}

fn has_dead_slot(page: &[u8]) -> bool {
    (0..slot_count(page)).any(|i| {
        let base = HEADER_SIZE + i * SLOT_SIZE;
        base + SLOT_SIZE <= page.len() && page[base + 4] == 0
    })
}

pub fn can_fit(page: &[u8], payload_len: usize) -> bool {
    let needed = payload_len + if has_dead_slot(page) { 0 } else { SLOT_SIZE };
    free_space(page) >= needed
}

/// Maximum payload that can ever fit in an empty heap page.
pub fn max_payload() -> usize {
    PAGE_SIZE - HEADER_SIZE - SLOT_SIZE
}

fn slot_offset_len(page: &[u8], slot: usize) -> (usize, usize, bool) {
    let base = HEADER_SIZE + slot * SLOT_SIZE;
    let offset = u16::from_le_bytes(page[base..base + 2].try_into().unwrap()) as usize;
    let len = u16::from_le_bytes(page[base + 2..base + 4].try_into().unwrap()) as usize;
    let live = page[base + 4] == 1;
    (offset, len, live)
}

/// Insert payload into a heap page; returns slot index, or None if it
/// does not fit in this page.
pub fn insert_record(page: &mut [u8], payload: &[u8]) -> Option<u16> {
    if page.len() != PAGE_SIZE
        || HEADER_SIZE + slot_count(page) * SLOT_SIZE > data_start(page)
        || data_start(page) > PAGE_SIZE
        || !can_fit(page, payload.len())
    {
        return None;
    }
    let new_start = data_start(page) - payload.len();
    page[new_start..new_start + payload.len()].copy_from_slice(payload);
    set_data_start(page, new_start);
    // Reuse a dead slot if one exists.
    for i in 0..slot_count(page) {
        let base = HEADER_SIZE + i * SLOT_SIZE;
        if base + SLOT_SIZE <= PAGE_SIZE && page[base + 4] == 0 {
            page[base..base + 2].copy_from_slice(&(new_start as u16).to_le_bytes());
            page[base + 2..base + 4].copy_from_slice(&(payload.len() as u16).to_le_bytes());
            page[base + 4] = 1;
            return Some(i as u16);
        }
    }
    let slot = slot_count(page);
    let base = HEADER_SIZE + slot * SLOT_SIZE;
    page[base..base + 2].copy_from_slice(&(new_start as u16).to_le_bytes());
    page[base + 2..base + 4].copy_from_slice(&(payload.len() as u16).to_le_bytes());
    page[base + 4] = 1;
    set_slot_count(page, slot + 1);
    Some(slot as u16)
}

pub fn get_record(page: &[u8], slot: u16) -> Option<&[u8]> {
    // Defensive bounds even for pages that never went through
    // verify(): a crafted slot_count used to index past the page
    // and panic in slot_offset_len.
    if page.len() != PAGE_SIZE || (slot as usize) >= slot_count(page) {
        return None;
    }
    let base = HEADER_SIZE + slot as usize * SLOT_SIZE;
    if base + SLOT_SIZE > PAGE_SIZE {
        return None;
    }
    let (offset, len, live) = slot_offset_len(page, slot as usize);
    if !live
        || offset < HEADER_SIZE
        || offset
            .checked_add(len)
            .map(|e| e > PAGE_SIZE)
            .unwrap_or(true)
    {
        return None;
    }
    Some(&page[offset..offset + len])
}

pub fn delete_record(page: &mut [u8], slot: u16) -> bool {
    if page.len() != PAGE_SIZE
        || (slot as usize) >= slot_count(page)
        || HEADER_SIZE + slot as usize * SLOT_SIZE + SLOT_SIZE > PAGE_SIZE
    {
        return false;
    }
    let base = HEADER_SIZE + slot as usize * SLOT_SIZE;
    let was_live = page[base + 4] == 1;
    page[base + 4] = 0;
    was_live
}

/// All live (slot, payload) pairs.
pub fn live_records(page: &[u8]) -> Vec<(u16, Vec<u8>)> {
    let mut out = Vec::new();
    for i in 0..slot_count(page) {
        if let Some(payload) = get_record(page, i as u16) {
            out.push((i as u16, payload.to_vec()));
        }
    }
    out
}

/// Compute and store the page checksum (called before every write).
pub fn finalize_checksum(page: &mut [u8]) {
    page[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&[0, 0, 0, 0]);
    let crc = crc32(page);
    page[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
}

/// Verify magic, version, expected id and checksum. All-zero pages are
/// reported by the caller before calling this (allocated-but-never-written).
pub fn verify(page: &[u8], expected: PageId) -> Result<()> {
    if page.len() != PAGE_SIZE {
        return Err(VaziError::corrupt(format!(
            "page {} has wrong size {}",
            expected.0,
            page.len()
        )));
    }
    if &page[0..4] != MAGIC {
        return Err(VaziError::corrupt(format!(
            "page {}: bad magic (corruption or not an VAZI file)",
            expected.0
        )));
    }
    if page[13] != FORMAT_VERSION {
        return Err(VaziError::new(
            vazi_core::ErrorCode::UnsupportedVersion,
            format!(
                "page {}: unsupported format version {}",
                expected.0, page[13]
            ),
        ));
    }
    if page_id(page) != expected {
        return Err(VaziError::corrupt(format!(
            "page id mismatch: expected {}, found {}",
            expected.0,
            page_id(page).0
        )));
    }
    let stored = u32::from_le_bytes(
        page[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4]
            .try_into()
            .unwrap(),
    );
    let mut copy = page.to_vec();
    copy[CHECKSUM_OFFSET..CHECKSUM_OFFSET + 4].copy_from_slice(&[0, 0, 0, 0]);
    if crc32(&copy) != stored {
        return Err(VaziError::corrupt(format!(
            "page {}: checksum mismatch (corruption detected)",
            expected.0
        )));
    }
    // Slot-directory bounds (heap pages): the CRC proves the bytes
    // are as written, not that they are sane — a crafted or
    // bug-written page can carry a valid CRC over a slot directory
    // that points outside the page, and readers used to panic or
    // return header bytes as records. Other page types use the
    // body differently and keep their own parsers.
    if matches!(page_type(page), Ok(PageType::Heap)) {
        let slots = slot_count(page);
        let dir_end = HEADER_SIZE + slots * SLOT_SIZE;
        let start = data_start(page);
        if dir_end > PAGE_SIZE || start < dir_end || start > PAGE_SIZE {
            return Err(VaziError::corrupt(format!(
                "page {}: slot directory out of bounds (slots={slots}, data_start={start})",
                expected.0
            )));
        }
        for i in 0..slots {
            let (offset, len, live) = slot_offset_len(page, i);
            let state = page[HEADER_SIZE + i * SLOT_SIZE + 4];
            if state > 1 {
                return Err(VaziError::corrupt(format!(
                    "page {} slot {i}: invalid state {state}",
                    expected.0
                )));
            }
            if live
                && (offset < start
                    || offset
                        .checked_add(len)
                        .map(|e| e > PAGE_SIZE)
                        .unwrap_or(true))
            {
                return Err(VaziError::corrupt(format!(
                    "page {} slot {i}: record range {offset}..{} out of bounds",
                    expected.0,
                    offset.saturating_add(len)
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slotted_page_insert_get_delete_reuse() {
        let mut page = new_page(PageId(1), PageType::Heap);
        let s0 = insert_record(&mut page, b"hello").unwrap();
        let s1 = insert_record(&mut page, b"world!").unwrap();
        assert_eq!(get_record(&page, s0), Some(&b"hello"[..]));
        assert_eq!(get_record(&page, s1), Some(&b"world!"[..]));
        assert!(delete_record(&mut page, s0));
        assert_eq!(get_record(&page, s0), None);
        let s2 = insert_record(&mut page, b"again").unwrap();
        assert_eq!(s2, s0, "dead slot should be reused");
        assert_eq!(live_records(&page).len(), 2);
    }

    #[test]
    fn page_fills_and_reports_no_space() {
        let mut page = new_page(PageId(1), PageType::Heap);
        let payload = vec![7u8; 1000];
        let mut n = 0;
        while insert_record(&mut page, &payload).is_some() {
            n += 1;
        }
        assert_eq!(n, 8); // 8*1000 + slots fits in 8192-64
        assert!(!can_fit(&page, 1000));
    }

    #[test]
    fn checksum_detects_single_byte_corruption() {
        let mut page = new_page(PageId(3), PageType::Heap);
        insert_record(&mut page, b"important data").unwrap();
        finalize_checksum(&mut page);
        verify(&page, PageId(3)).unwrap();
        for pos in [0usize, 12, 100, PAGE_SIZE - 1] {
            let mut bad = page.clone();
            bad[pos] ^= 0x01;
            assert!(verify(&bad, PageId(3)).is_err(), "flip at {pos} undetected");
        }
        assert!(verify(&page, PageId(4)).is_err());
    }
    #[test]
    fn verify_rejects_crafted_slot_directory_with_valid_crc() {
        // Valid CRC, insane directory: slot_count beyond the page.
        let mut page = new_page(PageId(1), PageType::Heap);
        insert_record(&mut page, b"hello").unwrap();
        page[28..30].copy_from_slice(&60_000u16.to_le_bytes());
        finalize_checksum(&mut page);
        assert!(verify(&page, PageId(1)).is_err());
        // Readers must not panic on such a page either.
        assert_eq!(get_record(&page, 5000), None);
        let _ = live_records(&page); // must not panic

        // Live slot pointing into the header.
        let mut page = new_page(PageId(1), PageType::Heap);
        let s = insert_record(&mut page, b"hello").unwrap();
        let base = HEADER_SIZE + s as usize * SLOT_SIZE;
        page[base..base + 2].copy_from_slice(&8u16.to_le_bytes());
        finalize_checksum(&mut page);
        assert!(verify(&page, PageId(1)).is_err());

        // data_start before the directory end.
        let mut page = new_page(PageId(1), PageType::Heap);
        insert_record(&mut page, b"hello").unwrap();
        page[30..32].copy_from_slice(&64u16.to_le_bytes());
        finalize_checksum(&mut page);
        assert!(verify(&page, PageId(1)).is_err());

        // A sane page still verifies.
        let mut page = new_page(PageId(1), PageType::Heap);
        insert_record(&mut page, b"hello").unwrap();
        finalize_checksum(&mut page);
        verify(&page, PageId(1)).unwrap();
    }
}
