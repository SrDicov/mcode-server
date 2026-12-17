//! HTTP-side attachment decoding, base64, and persisted media reads.

use std::fs::OpenOptions;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use crate::types::V2FileInput;

pub const MAX_MEDIA_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_FILES_PER_PROMPT: usize = 8;

#[derive(Clone, Debug)]
pub struct UploadFile {
    pub name: String,
    pub bytes: Vec<u8>,
}

fn decode_b64(input: &str, max_bytes: usize) -> Result<Vec<u8>, String> {
    let s = input.trim();
    let max_wire = max_bytes.div_ceil(3) * 4 + 4;
    if s.len() > max_wire {
        return Err(format!(
            "attachment exceeds {} MiB",
            MAX_MEDIA_BYTES / (1024 * 1024)
        ));
    }
    let s = s.trim_end_matches('=');
    if s.len() % 4 == 1 {
        return Err("invalid base64 attachment".into());
    }
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let mut acc = 0u32;
    let mut bits = 0u8;
    for b in s.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return Err("invalid base64 attachment".into()),
        };
        acc = (acc << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1u32 << bits) - 1;
            if out.len() > max_bytes {
                return Err(format!(
                    "attachment exceeds {} MiB",
                    MAX_MEDIA_BYTES / (1024 * 1024)
                ));
            }
        }
    }
    if bits > 0 && acc != 0 {
        return Err("invalid base64 attachment".into());
    }
    if out.is_empty() {
        return Err("attachment is empty".into());
    }
    Ok(out)
}

pub fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map_or(0, u32::from);
        let b2 = chunk.get(2).copied().map_or(0, u32::from);
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn clean_name(raw: Option<&str>) -> String {
    let s = raw.unwrap_or("").trim();
    let s: String = s.chars().filter(|c| !c.is_control()).take(200).collect();
    if s.is_empty() { "Attachment".into() } else { s }
}

fn parse_data_url(uri: &str) -> Result<(String, Vec<u8>), String> {
    let rest = uri
        .strip_prefix("data:")
        .ok_or_else(|| "only data: URLs are supported for attachments".to_string())?;
    let (meta, payload) = rest
        .split_once(',')
        .ok_or_else(|| "malformed data URL".to_string())?;
    let mut fields = meta.split(';');
    let mime = fields.next().unwrap_or("").trim();
    if mime.is_empty() || mime.len() > 128 || !mime.contains('/') {
        return Err("malformed data URL MIME type".into());
    }
    if !fields.any(|f| f.eq_ignore_ascii_case("base64")) {
        return Err("data URL must be base64 encoded".into());
    }
    let bytes = decode_b64(payload, MAX_MEDIA_BYTES)?;
    Ok((mime.to_ascii_lowercase(), bytes))
}

pub fn parse_file_input(file: &V2FileInput) -> Result<UploadFile, String> {
    let name = clean_name(file.name.as_deref());
    if let Some(uri) = file.uri.as_deref().filter(|u| !u.trim().is_empty()) {
        let (_, bytes) = parse_data_url(uri.trim())?;
        return Ok(UploadFile { name, bytes });
    }
    if let Some(data) = file.data.as_deref().filter(|d| !d.trim().is_empty()) {
        let mime = file
            .mime
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .ok_or_else(|| "file data requires mime".to_string())?;
        if mime.len() > 128 {
            return Err("file MIME type too long".into());
        }
        let bytes = decode_b64(data, MAX_MEDIA_BYTES)?;
        return Ok(UploadFile { name, bytes });
    }
    Err("attachment has no uri or data".into())
}

/// Reads a persisted media blob from `<state_dir>/media/<id>.bin`.
///
/// shortcut: history serves persisted blobs without re-verifying `<id>.sha256`; daemon verifies on model use.
pub fn load_media_file(media_dir: &Path, id: u64) -> Option<Vec<u8>> {
    let path = media_dir.join(format!("{id}.bin"));
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    if !f.metadata().ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    f.by_ref()
        .take(MAX_MEDIA_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > MAX_MEDIA_BYTES {
        return None;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(uri: Option<&str>, data: Option<&str>, mime: Option<&str>) -> V2FileInput {
        V2FileInput {
            uri: uri.map(str::to_string),
            data: data.map(str::to_string),
            mime: mime.map(str::to_string),
            name: Some("photo.png".into()),
            mention: None,
        }
    }

    #[test]
    fn parses_data_url_and_rejects_bad_or_oversized_payloads() {
        let png = b"\x89PNG\r\n\x1a\npayload";
        let b64 = encode_base64(png);
        let f = parse_file_input(&input(
            Some(&format!("data:image/png;base64,{b64}")),
            None,
            None,
        ))
        .unwrap();
        assert_eq!(f.name, "photo.png");
        assert_eq!(f.bytes, png);

        let f2 = parse_file_input(&input(None, Some(&b64), Some("image/png"))).unwrap();
        assert_eq!(f2.bytes, png);
        assert!(parse_file_input(&input(Some("https://example.com/a.png"), None, None)).is_err());
        assert!(parse_file_input(&input(Some("data:image/png,raw"), None, None)).is_err());
        assert!(parse_file_input(&input(Some("data:image/png;base64,!!!"), None, None)).is_err());
        let huge = "A".repeat(MAX_MEDIA_BYTES.div_ceil(3) * 4 + 8);
        assert!(
            parse_file_input(&input(
                Some(&format!("data:image/png;base64,{huge}")),
                None,
                None
            ))
            .is_err()
        );
        assert!(decode_b64(&encode_base64(b"abc"), 2).is_err());
        assert_eq!(encode_base64(b"abc"), "YWJj");
        assert_eq!(encode_base64(b"ab"), "YWI=");
    }
}
