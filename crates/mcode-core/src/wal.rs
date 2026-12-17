//! Binary WAL header and CRC32C codec (`#![no_std]`, zero `unsafe`).
//!
//! `RecordKind` discriminants are append-only and never recycled across `VERSION = 1`.
//! Any future breaking layout bumps `VERSION` and requires explicit migration.

pub const WAL_FILE: &str = "events.wal";
pub const MAGIC: [u8; 4] = *b"IFDW";
pub const VERSION: u8 = 1;
pub const HEADER_LEN: usize = 32;

/// Append-only WAL record kind tags for format `VERSION = 1`.
/// Discriminant values must never be reassigned or recycled.
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RecordKind {
    TurnStart = 0,
    Msg = 1,
    LlmDelta = 2,
    ToolIntent = 3,
    ToolResult = 4,
    Audit = 5,
    ModelSet = 6,
}

impl RecordKind {
    /// Converts a raw `u8` tag into a known `RecordKind` for `VERSION = 1`.
    #[must_use]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(RecordKind::TurnStart),
            1 => Some(RecordKind::Msg),
            2 => Some(RecordKind::LlmDelta),
            3 => Some(RecordKind::ToolIntent),
            4 => Some(RecordKind::ToolResult),
            5 => Some(RecordKind::Audit),
            6 => Some(RecordKind::ModelSet),
            _ => None,
        }
    }
}

/// Binary WAL record header: 32 bytes little-endian.
/// `crc32c` covers header bytes `[0..28]` (with CRC zeroed) followed by payload bytes.
#[repr(C)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct WalRecordHeader {
    pub magic: [u8; 4],
    pub version: u8,
    pub kind: u8,
    pub flags: u16,
    pub lsn: u64,
    pub session_id: u64,
    pub payload_len: u32,
    pub crc32c: u32,
}

const fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

static CRC_TABLE: [u32; 256] = crc_table();

/// Computes Castagnoli CRC32C over `data`.
#[must_use]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_update(0xFFFF_FFFF, data) ^ 0xFFFF_FFFF
}

fn crc32c_update(mut crc: u32, data: &[u8]) -> u32 {
    for &b in data {
        crc = CRC_TABLE[((crc ^ u32::from(b)) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc
}

impl WalRecordHeader {
    /// Builds a checksummed header for `payload`.
    #[must_use]
    pub fn signed(kind: RecordKind, flags: u16, lsn: u64, session_id: u64, payload: &[u8]) -> Self {
        let mut header = WalRecordHeader {
            magic: MAGIC,
            version: VERSION,
            kind: kind as u8,
            flags,
            lsn,
            session_id,
            payload_len: payload.len() as u32,
            crc32c: 0,
        };
        header.crc32c = header.compute_crc(payload);
        header
    }

    /// Encodes the 32-byte little-endian header into `out`.
    pub fn encode_into(&self, out: &mut [u8; HEADER_LEN]) {
        out[0..4].copy_from_slice(&self.magic);
        out[4] = self.version;
        out[5] = self.kind;
        out[6..8].copy_from_slice(&self.flags.to_le_bytes());
        out[8..16].copy_from_slice(&self.lsn.to_le_bytes());
        out[16..24].copy_from_slice(&self.session_id.to_le_bytes());
        out[24..28].copy_from_slice(&self.payload_len.to_le_bytes());
        out[28..32].copy_from_slice(&self.crc32c.to_le_bytes());
    }

    /// Decodes a 32-byte little-endian header from `bytes`.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let raw: &[u8; HEADER_LEN] = bytes.first_chunk()?;
        Some(WalRecordHeader {
            magic: [raw[0], raw[1], raw[2], raw[3]],
            version: raw[4],
            kind: raw[5],
            flags: u16::from_le_bytes([raw[6], raw[7]]),
            lsn: u64::from_le_bytes([
                raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
            ]),
            session_id: u64::from_le_bytes([
                raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
            ]),
            payload_len: u32::from_le_bytes([raw[24], raw[25], raw[26], raw[27]]),
            crc32c: u32::from_le_bytes([raw[28], raw[29], raw[30], raw[31]]),
        })
    }

    /// Computes the expected CRC32C for this header and `payload`.
    #[must_use]
    pub fn compute_crc(&self, payload: &[u8]) -> u32 {
        let mut head = [0u8; HEADER_LEN];
        let mut zeroed = *self;
        zeroed.crc32c = 0;
        zeroed.encode_into(&mut head);
        crc32c_update(crc32c_update(0xFFFF_FFFF, &head[..28]), payload) ^ 0xFFFF_FFFF
    }

    /// Validates magic, version, known kind, declared length, and CRC32C.
    #[must_use]
    pub fn valid(&self, payload: &[u8]) -> bool {
        self.magic == MAGIC
            && self.version == VERSION
            && RecordKind::from_u8(self.kind).is_some()
            && self.payload_len as usize == payload.len()
            && self.compute_crc(payload) == self.crc32c
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::{align_of, offset_of, size_of};
    use std::vec::Vec;
    use tear_pbt::prelude::*;

    #[test]
    fn header_layout_is_32_bytes() {
        assert_eq!(size_of::<WalRecordHeader>(), 32);
        assert_eq!(offset_of!(WalRecordHeader, magic), 0);
        assert_eq!(offset_of!(WalRecordHeader, version), 4);
        assert_eq!(offset_of!(WalRecordHeader, kind), 5);
        assert_eq!(offset_of!(WalRecordHeader, flags), 6);
        assert_eq!(offset_of!(WalRecordHeader, lsn), 8);
        assert_eq!(offset_of!(WalRecordHeader, session_id), 16);
        assert_eq!(offset_of!(WalRecordHeader, payload_len), 24);
        assert_eq!(offset_of!(WalRecordHeader, crc32c), 28);
        let _ = align_of::<WalRecordHeader>();
    }

    #[test]
    fn crc32c_check_vector_and_bit_flips() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        let h = WalRecordHeader::signed(RecordKind::ModelSet, 0, 7, 3, b"hello");
        assert!(h.valid(b"hello"));

        let mut bad_payload = *b"hello";
        bad_payload[0] ^= 1;
        assert!(!h.valid(&bad_payload));

        let mut bad_head = h;
        bad_head.lsn ^= 1;
        assert!(!bad_head.valid(b"hello"));

        let mut bad_kind = WalRecordHeader::signed(RecordKind::Msg, 0, 1, 1, b"x");
        bad_kind.kind = 99;
        bad_kind.crc32c = bad_kind.compute_crc(b"x");
        assert!(!bad_kind.valid(b"x"));
    }

    #[tear_pbt::test]
    fn wal_header_roundtrips_and_rejects_bitflips(
        _cx: &mut PropCx,
        lsn: u64,
        session_id: u64,
        payload: Vec<u8>,
        flip_at: u16,
    ) {
        let header = WalRecordHeader::signed(RecordKind::Msg, 0, lsn, session_id, &payload);
        let mut raw = [0u8; HEADER_LEN];
        header.encode_into(&mut raw);
        let decoded = WalRecordHeader::decode(&raw).expect("32-byte header");
        prop_assert_eq!(decoded, header);
        prop_assert!(decoded.valid(&payload));

        let mut mutated = raw;
        let idx = (flip_at as usize) % HEADER_LEN;
        mutated[idx] ^= 0x01;
        let bad = WalRecordHeader::decode(&mutated).expect("mutated 32-byte header");
        prop_assert!(!bad.valid(&payload));
    }

    #[test]
    #[ignore = "heavy 1M-iteration WAL codec & bitflip fuzz check; run with --ignored"]
    fn fuzz_wal_1m() {
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut payload = [0u8; 64];
        let mut raw = [0u8; HEADER_LEN];
        for i in 0..1_000_000u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let len = (rng as usize) % payload.len();
            for (idx, b) in payload[..len].iter_mut().enumerate() {
                *b = ((rng >> ((idx % 8) * 8)) ^ (i + idx as u64)) as u8;
            }
            let h = WalRecordHeader::signed(RecordKind::Msg, 0, i + 1, 7, &payload[..len]);
            h.encode_into(&mut raw);
            let dec = WalRecordHeader::decode(&raw).unwrap();
            assert!(dec.valid(&payload[..len]));
            let mut corrupted = raw;
            corrupted[(rng as usize) % HEADER_LEN] ^= 1u8 << ((rng >> 8) & 7);
            assert!(
                !WalRecordHeader::decode(&corrupted)
                    .unwrap()
                    .valid(&payload[..len])
            );
        }
    }
}
