//! HTTP Basic authentication (`opencode` / `MCODE_HTTP_PASSWORD`) and query `auth_token`.

use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_USERNAME: &str = "opencode";
const MAX_SECRET_LEN: usize = 512;
const SESSION_TTL_SECONDS: u64 = 400 * 24 * 60 * 60;

#[derive(Clone, Debug)]
pub struct AuthConfig {
    username_hash: [u8; 32],
    password_hash: Option<[u8; 32]>,
    session_key: Option<[u8; 32]>,
    basic_header: Option<String>,
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&sha256(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(64 + msg.len());
    let mut outer = Vec::with_capacity(96);
    for b in block {
        inner.push(b ^ 0x36);
    }
    for b in block {
        outer.push(b ^ 0x5c);
    }
    inner.extend_from_slice(msg);
    outer.extend_from_slice(&sha256(&inner));
    sha256(&outer)
}

fn session_key(password: &str) -> [u8; 32] {
    hmac_sha256(password.as_bytes(), b"opencode-session-v1")
}

pub fn base64_url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map_or(0, u32::from);
        let b2 = chunk.get(2).copied().map_or(0, u32::from);
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        }
    }
    out
}

impl AuthConfig {
    /// Loads HTTP auth settings from environment / `0600` password file.
    /// Fails closed when binding outside loopback without a configured password.
    pub fn load(bind_addr: SocketAddr) -> Result<Self, String> {
        let username = std::env::var("MCODE_HTTP_USERNAME")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_USERNAME.to_string());
        let password = resolve_password()?;
        if password.is_none() && !bind_addr.ip().is_loopback() {
            return Err(format!(
                "MCODE_HTTP_PASSWORD (or MCODE_HTTP_PASSWORD_FILE) is required when binding non-loopback address {bind_addr}"
            ));
        }
        let basic_header = password.as_ref().map(|p| {
            let raw = format!("{username}:{p}");
            format!("Basic {}", crate::attach::encode_base64(raw.as_bytes()))
        });
        Ok(Self {
            username_hash: sha256(username.as_bytes()),
            password_hash: password.as_deref().map(|p| sha256(p.as_bytes())),
            session_key: password.as_deref().map(session_key),
            basic_header,
        })
    }

    pub fn basic_header(&self) -> Option<&str> {
        self.basic_header.as_deref()
    }

    /// Signs a long-lived session token accepted as the Basic password (pairing links).
    pub fn issue_session(&self) -> Option<String> {
        let key = self.session_key?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
        let stamp = now.saturating_add(SESSION_TTL_SECONDS).to_string();
        let mac = hmac_sha256(&key, stamp.as_bytes());
        Some(format!("{stamp}.{}", base64_url_encode(&mac)))
    }

    fn verify_session(&self, token: &str) -> bool {
        let Some(key) = self.session_key else {
            return false;
        };
        let Some((stamp, mac)) = token.split_once('.') else {
            return false;
        };
        if stamp.is_empty() || stamp.len() > 20 || !stamp.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        let expected = hmac_sha256(&key, stamp.as_bytes());
        let Some(actual) = decode_base64(mac) else {
            return false;
        };
        let Ok(actual) = <[u8; 32]>::try_from(actual.as_slice()) else {
            return false;
        };
        ct_eq_32(&actual, &expected)
    }

    pub fn authorize(&self, auth_header: Option<&str>, query_token: Option<&str>) -> bool {
        let Some(expected_pass) = self.password_hash else {
            return true;
        };
        let encoded = if let Some(tok) = query_token.filter(|s| !s.is_empty()) {
            tok
        } else if let Some(hdr) = auth_header {
            let trimmed = hdr.trim();
            let Some((scheme, rest)) = trimmed.split_at_checked(6) else {
                return false;
            };
            if !scheme.eq_ignore_ascii_case("basic ") {
                return false;
            }
            let rest = rest.trim();
            if rest.is_empty() {
                return false;
            }
            rest
        } else {
            return false;
        };
        let Some(raw) = decode_base64(encoded) else {
            return false;
        };
        let Ok(creds) = std::str::from_utf8(&raw) else {
            return false;
        };
        let Some((user, pass)) = creds.split_once(':') else {
            return false;
        };
        let user_ok = ct_eq_32(&sha256(user.as_bytes()), &self.username_hash);
        let trimmed = pass.trim_end_matches(['\r', '\n']);
        let pass_ok = ct_eq_32(&sha256(pass.as_bytes()), &expected_pass)
            || ct_eq_32(&sha256(trimmed.as_bytes()), &expected_pass)
            || self.verify_session(pass);
        user_ok & pass_ok
    }
}

/// Browsers drop native Basic auth prompts on background `fetch()` calls when
/// `WWW-Authenticate` is omitted for non-navigation `Sec-Fetch-Mode` requests.
pub fn should_send_www_authenticate(sec_fetch_mode: Option<&str>) -> bool {
    match sec_fetch_mode.map(str::trim) {
        None | Some("") => true,
        Some(mode) => mode.eq_ignore_ascii_case("navigate"),
    }
}

fn resolve_password() -> Result<Option<String>, String> {
    if let Ok(pw) = std::env::var("MCODE_HTTP_PASSWORD") {
        let trimmed = pw.trim();
        if !trimmed.is_empty() {
            if trimmed.len() > MAX_SECRET_LEN {
                return Err("MCODE_HTTP_PASSWORD exceeds 512 bytes".into());
            }
            return Ok(Some(trimmed.to_string()));
        }
    }
    if let Ok(path) = std::env::var("MCODE_HTTP_PASSWORD_FILE") {
        let trimmed = path.trim();
        if !trimmed.is_empty() {
            let meta = fs::symlink_metadata(Path::new(trimmed))
                .map_err(|e| format!("MCODE_HTTP_PASSWORD_FILE {trimmed}: {e}"))?;
            if !meta.is_file() {
                return Err(format!(
                    "MCODE_HTTP_PASSWORD_FILE {trimmed} must be a regular file"
                ));
            }
            let mode = meta.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(format!(
                    "MCODE_HTTP_PASSWORD_FILE {trimmed} has mode {mode:#o}; 0600 required"
                ));
            }
            let raw = fs::read_to_string(trimmed)
                .map_err(|e| format!("read MCODE_HTTP_PASSWORD_FILE {trimmed}: {e}"))?;
            let pass = raw.lines().next().unwrap_or("").trim();
            if pass.is_empty() {
                return Err(format!("MCODE_HTTP_PASSWORD_FILE {trimmed} is empty"));
            }
            if pass.len() > MAX_SECRET_LEN {
                return Err("MCODE_HTTP_PASSWORD_FILE secret exceeds 512 bytes".into());
            }
            return Ok(Some(pass.to_string()));
        }
    }
    Ok(None)
}

fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= std::hint::black_box(a[i] ^ b[i]);
    }
    std::hint::black_box(diff) == 0
}

pub fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let s = input.trim().trim_end_matches('=');
    if s.len() > MAX_SECRET_LEN * 2 {
        return None;
    }
    let mut out = Vec::with_capacity((s.len() * 3) / 4);
    let mut acc = 0u32;
    let mut bits = 0u8;
    for b in s.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        acc = (acc << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1u32 << bits) - 1;
        }
    }
    if bits > 0 && acc != 0 {
        return None;
    }
    Some(out)
}

pub fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64) * 8;
    let rem = (data.len() + 9) % 64;
    let pad_zeros = if rem == 0 { 0 } else { 64 - rem };
    let mut padded = Vec::with_capacity(data.len() + 9 + pad_zeros);
    padded.extend_from_slice(data);
    padded.push(0x80);
    padded.resize(padded.len() + pad_zeros, 0);
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        let add = [a, b, c, d, e, f, g, hh];
        for i in 0..8 {
            h[i] = h[i].wrapping_add(add[i]);
        }
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_nist_vectors() {
        let hex = |d: [u8; 32]| -> String { d.iter().map(|b| format!("{b:02x}")).collect() };
        assert_eq!(
            hex(sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex(sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn basic_auth_validates_user_password_and_query_token() {
        let cfg = AuthConfig {
            username_hash: sha256(b"opencode"),
            password_hash: Some(sha256(b"s3cr3t:pw")),
            session_key: Some(session_key("s3cr3t:pw")),
            basic_header: None,
        };
        // base64("opencode:s3cr3t:pw") = b3BlbmNvZGU6czNjcjN0OnB3
        assert!(cfg.authorize(Some("Basic b3BlbmNvZGU6czNjcjN0OnB3"), None));
        assert!(cfg.authorize(Some("basic b3BlbmNvZGU6czNjcjN0OnB3"), None));
        assert!(cfg.authorize(None, Some("b3BlbmNvZGU6czNjcjN0OnB3")));
        // Trailing CR/LF pasted from a password file is tolerated.
        let crlf = crate::attach::encode_base64(b"opencode:s3cr3t:pw\r\n");
        assert!(cfg.authorize(Some(&format!("Basic {crlf}")), None));
        // base64("wrong:s3cr3t:pw") = d3Jvbmc6czNjcjN0OnB3
        assert!(!cfg.authorize(Some("Basic d3Jvbmc6czNjcjN0OnB3"), None));
        assert!(!cfg.authorize(None, None));

        let token = cfg.issue_session().unwrap();
        let creds = format!("opencode:{token}");
        let encoded = crate::attach::encode_base64(creds.as_bytes());
        assert!(cfg.authorize(Some(&format!("Basic {encoded}")), None));
        let mut tampered = token.clone();
        tampered.push('x');
        let creds = format!("opencode:{tampered}");
        let encoded = crate::attach::encode_base64(creds.as_bytes());
        assert!(!cfg.authorize(Some(&format!("Basic {encoded}")), None));
    }

    #[test]
    fn non_ascii_authorization_header_does_not_panic() {
        let cfg = AuthConfig {
            username_hash: sha256(b"opencode"),
            password_hash: Some(sha256(b"s3cr3t:pw")),
            session_key: Some(session_key("s3cr3t:pw")),
            basic_header: None,
        };
        assert!(!cfg.authorize(Some("aééé"), None));
        assert!(!cfg.authorize(Some("Basic ééé"), None));
        assert!(!cfg.authorize(Some("Basic "), None));
    }

    #[test]
    fn www_authenticate_challenge_respects_sec_fetch_mode() {
        assert!(should_send_www_authenticate(None));
        assert!(should_send_www_authenticate(Some("navigate")));
        assert!(!should_send_www_authenticate(Some("cors")));
        assert!(!should_send_www_authenticate(Some("same-origin")));
    }

    #[test]
    fn non_loopback_bind_without_password_fails_closed() {
        let addr: SocketAddr = "0.0.0.0:4096".parse().unwrap();
        let saved_pw = std::env::var("MCODE_HTTP_PASSWORD").ok();
        let saved_file = std::env::var("MCODE_HTTP_PASSWORD_FILE").ok();
        // SAFETY: unit test sequentially manipulates env vars only in this test.
        unsafe {
            std::env::remove_var("MCODE_HTTP_PASSWORD");
            std::env::remove_var("MCODE_HTTP_PASSWORD_FILE");
        }
        let res = AuthConfig::load(addr);
        unsafe {
            if let Some(v) = saved_pw {
                std::env::set_var("MCODE_HTTP_PASSWORD", v);
            }
            if let Some(v) = saved_file {
                std::env::set_var("MCODE_HTTP_PASSWORD_FILE", v);
            }
        }
        assert!(res.is_err());
    }
}
