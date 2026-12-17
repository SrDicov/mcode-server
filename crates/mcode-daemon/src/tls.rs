//! Non-blocking sockets, lazy `rustls::ClientConfig`, sans-IO TLS driver, and HTTP/1.1 framing.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::os::unix::io::{AsRawFd, FromRawFd, RawFd};
use std::sync::Arc;

use mcode_core::mcd::ErrorCode;
use rustls::pki_types::ServerName;

use crate::error::{Error, Result};

/// Parsed upstream base URL (`http://` or `https://`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BaseUrl {
    pub https: bool,
    pub host: String,
    pub port: u16,
    pub path_prefix: String,
}

impl BaseUrl {
    /// Parses `http://host[:port][/prefix]` or `https://host[:port][/prefix]`.
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim().trim_end_matches('/');
        let (https, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = trimmed.strip_prefix("http://") {
            (false, r)
        } else {
            return Err(Error::Config(format!(
                "unsupported scheme in base URL {raw:?}; expected http:// or https://"
            )));
        };
        let (authority, prefix) = match rest.find('/') {
            Some(i) => (&rest[..i], rest[i..].trim_end_matches('/').to_string()),
            None => (rest, String::new()),
        };
        if authority.is_empty() {
            return Err(Error::Config(format!("missing host in base URL {raw:?}")));
        }
        let default_port = if https { 443 } else { 80 };
        let (host, port) = parse_host_port(authority, default_port)?;
        Ok(Self {
            https,
            host,
            port,
            path_prefix: prefix,
        })
    }

    /// HTTP `Host` header value (omits default port).
    #[must_use]
    pub fn host_header(&self) -> String {
        let is_default = (self.https && self.port == 443) || (!self.https && self.port == 80);
        let formatted_host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        if is_default {
            formatted_host
        } else {
            format!("{formatted_host}:{}", self.port)
        }
    }

    /// Endpoint path for OpenAI-compatible chat completions.
    #[must_use]
    pub fn chat_path(&self) -> String {
        if self.path_prefix.ends_with("/chat/completions") {
            return self.path_prefix.clone();
        }
        if self.path_prefix.ends_with("/v1") {
            return format!("{}/chat/completions", self.path_prefix);
        }
        if self.path_prefix.is_empty() && self.host.contains("deepseek") {
            return "/chat/completions".to_string();
        }
        format!("{}/v1/chat/completions", self.path_prefix)
    }
}

fn parse_host_port(authority: &str, default_port: u16) -> Result<(String, u16)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let end = rest
            .find(']')
            .ok_or_else(|| Error::Config(format!("invalid IPv6 authority {authority:?}")))?;
        let host = rest[..end].to_string();
        let tail = &rest[end + 1..];
        let port = if let Some(p) = tail.strip_prefix(':') {
            p.parse::<u16>()
                .map_err(|_| Error::Config(format!("invalid port {p:?}")))?
        } else if tail.is_empty() {
            default_port
        } else {
            return Err(Error::Config(format!("invalid authority {authority:?}")));
        };
        return Ok((host, port));
    }
    if let Some((h, p)) = authority.rsplit_once(':')
        && !h.is_empty()
        && p.chars().all(|c| c.is_ascii_digit())
    {
        let port = p
            .parse::<u16>()
            .map_err(|_| Error::Config(format!("invalid port {p:?}")))?;
        return Ok((h.to_string(), port));
    }
    Ok((authority.to_string(), default_port))
}

/// Lazily initialized `rustls::ClientConfig` (`None` in cold idle until first `https://` turn).
#[derive(Default)]
pub struct LazyTlsConfig {
    cfg: Option<Arc<rustls::ClientConfig>>,
}

impl LazyTlsConfig {
    #[must_use]
    pub const fn new() -> Self {
        Self { cfg: None }
    }

    /// Returns cached config or constructs `rustls::ClientConfig` with `webpki-roots`.
    pub fn get_or_init(&mut self) -> Result<Arc<rustls::ClientConfig>> {
        if let Some(c) = &self.cfg {
            return Ok(Arc::clone(c));
        }
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        #[expect(
            deprecated,
            reason = "ring provider chosen over aws-lc-rs to keep musl binary under 1.8 MiB without CMake/C++"
        )]
        let provider = rustls::crypto::ring::default_provider();
        let cfg = Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(provider))
                .with_safe_default_protocol_versions()
                .map_err(|e| Error::Protocol(format!("tls config: {e}")))?
                .with_root_certificates(roots)
                .with_no_client_auth(),
        );
        self.cfg = Some(Arc::clone(&cfg));
        Ok(cfg)
    }
}

/// Opens a non-blocking TCP connection, returning `(stream, already_connected)`.
pub fn connect_tcp_nonblocking(host: &str, port: u16) -> Result<(TcpStream, bool)> {
    let mut addrs = (host, port)
        .to_socket_addrs()
        .map_err(|e| Error::Mcd(ErrorCode::Internal, format!("resolve {host}:{port}: {e}")))?;
    let addr: SocketAddr = addrs.next().ok_or_else(|| {
        Error::Mcd(
            ErrorCode::Internal,
            format!("no resolved address for {host}:{port}"),
        )
    })?;

    let family = match addr {
        SocketAddr::V4(_) => libc::AF_INET,
        SocketAddr::V6(_) => libc::AF_INET6,
    };
    // SAFETY: valid domain/type/protocol arguments; returns owning fd or `-1`.
    let fd = unsafe {
        libc::socket(
            family,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error().into());
    }
    // Wrap immediately so any error path drops cleanly (without retry on close).
    // SAFETY: `fd` was just allocated by `socket(2)` and is uniquely owned.
    let stream = unsafe { TcpStream::from_raw_fd(fd) };

    let rc = match addr {
        SocketAddr::V4(v4) => {
            let sa = libc::sockaddr_in {
                sin_family: libc::AF_INET as libc::sa_family_t,
                sin_port: v4.port().to_be(),
                sin_addr: libc::in_addr {
                    s_addr: u32::from_ne_bytes(v4.ip().octets()),
                },
                sin_zero: [0; 8],
            };
            // SAFETY: `fd` is a live AF_INET socket and `sa` has matching size.
            unsafe {
                libc::connect(
                    fd,
                    (&raw const sa).cast::<libc::sockaddr>(),
                    std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                )
            }
        }
        SocketAddr::V6(v6) => {
            let sa = libc::sockaddr_in6 {
                sin6_family: libc::AF_INET6 as libc::sa_family_t,
                sin6_port: v6.port().to_be(),
                sin6_flowinfo: v6.flowinfo(),
                sin6_addr: libc::in6_addr {
                    s6_addr: v6.ip().octets(),
                },
                sin6_scope_id: v6.scope_id(),
            };
            // SAFETY: `fd` is a live AF_INET6 socket and `sa` has matching size.
            unsafe {
                libc::connect(
                    fd,
                    (&raw const sa).cast::<libc::sockaddr>(),
                    std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
                )
            }
        }
    };
    if rc == 0 {
        return Ok((stream, true));
    }
    let err = io::Error::last_os_error();
    if err.raw_os_error() == Some(libc::EINPROGRESS) {
        return Ok((stream, false));
    }
    Err(err.into())
}

/// Checks `SO_ERROR` after non-blocking `connect()` completes on `EPOLLOUT`.
pub fn take_so_error(fd: RawFd) -> io::Result<()> {
    let mut val: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: valid `fd` and mutable stack output pointer with exact length.
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_ERROR,
            (&raw mut val).cast::<libc::c_void>(),
            &raw mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if val != 0 {
        return Err(io::Error::from_raw_os_error(val));
    }
    Ok(())
}

/// Non-blocking sans-IO transport over plain TCP or `rustls::ClientConnection`.
pub struct UpstreamTransport {
    pub stream: TcpStream,
    pub tls: Option<rustls::ClientConnection>,
    tx_buf: Vec<u8>,
    tx_off: usize,
}

impl UpstreamTransport {
    /// Attaches a connected/connecting TCP socket and initializes TLS client state if `https`.
    pub fn new(
        stream: TcpStream,
        base: &BaseUrl,
        tls_cfg: &mut LazyTlsConfig,
        request_bytes: Vec<u8>,
    ) -> Result<Self> {
        let tls = if base.https {
            let cfg = tls_cfg.get_or_init()?;
            let server_name = ServerName::try_from(base.host.clone())
                .map_err(|_| Error::Config(format!("invalid TLS server name {:?}", base.host)))?;
            Some(
                rustls::ClientConnection::new(cfg, server_name)
                    .map_err(|e| Error::Protocol(format!("tls init: {e}")))?,
            )
        } else {
            None
        };
        Ok(Self {
            stream,
            tls,
            tx_buf: request_bytes,
            tx_off: 0,
        })
    }

    #[must_use]
    pub fn fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }

    /// Returns `true` when `EPOLLOUT` must stay armed (`tx_buf` or TLS handshake/alert bytes pending).
    #[must_use]
    pub fn wants_write(&self) -> bool {
        if self.tx_off < self.tx_buf.len() {
            return true;
        }
        self.tls.as_ref().is_some_and(|c| c.wants_write())
    }

    /// Pushes plaintext request bytes into TLS and flushes socket output until drained or `WouldBlock`.
    pub fn drive_write(&mut self) -> Result<()> {
        if let Some(tls) = &mut self.tls {
            while self.tx_off < self.tx_buf.len() && !tls.is_handshaking() {
                let n = tls
                    .writer()
                    .write(&self.tx_buf[self.tx_off..])
                    .map_err(Error::Io)?;
                if n == 0 {
                    break;
                }
                self.tx_off += n;
            }
            if self.tx_off == self.tx_buf.len() && !self.tx_buf.is_empty() {
                self.tx_buf.clear();
                self.tx_off = 0;
            }
            while tls.wants_write() {
                match tls.write_tls(&mut self.stream) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            // Flush plaintext if handshake just finished inside write phase.
            if !tls.is_handshaking() && self.tx_off < self.tx_buf.len() {
                while self.tx_off < self.tx_buf.len() {
                    let n = tls.writer().write(&self.tx_buf[self.tx_off..])?;
                    if n == 0 {
                        break;
                    }
                    self.tx_off += n;
                }
                if self.tx_off == self.tx_buf.len() {
                    self.tx_buf.clear();
                    self.tx_off = 0;
                }
                while tls.wants_write() {
                    match tls.write_tls(&mut self.stream) {
                        Ok(0) => break,
                        Ok(_) => {}
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            return Ok(());
        }

        while self.tx_off < self.tx_buf.len() {
            match self.stream.write(&self.tx_buf[self.tx_off..]) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "upstream socket write zero",
                    )
                    .into());
                }
                Ok(n) => self.tx_off += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
        if self.tx_off == self.tx_buf.len() && !self.tx_buf.is_empty() {
            self.tx_buf.clear();
            self.tx_off = 0;
        }
        Ok(())
    }

    /// Reads plaintext HTTP bytes into `dst`, returning `Ok(None)` when `WouldBlock` and `Ok(Some(0))` on EOF.
    pub fn drive_read(&mut self, dst: &mut [u8]) -> Result<Option<usize>> {
        if let Some(tls) = &mut self.tls {
            loop {
                match tls.read_tls(&mut self.stream) {
                    Ok(0) => {
                        tls.process_new_packets()
                            .map_err(|e| Error::Protocol(format!("tls packet: {e}")))?;
                        return match tls.reader().read(dst) {
                            Ok(n) => Ok(Some(n)),
                            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(Some(0)),
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(Some(0)),
                            Err(e) => Err(e.into()),
                        };
                    }
                    Ok(_) => {
                        tls.process_new_packets()
                            .map_err(|e| Error::Protocol(format!("tls packet: {e}")))?;
                        if !tls.is_handshaking() && self.tx_off < self.tx_buf.len() {
                            while self.tx_off < self.tx_buf.len() {
                                let written = tls.writer().write(&self.tx_buf[self.tx_off..])?;
                                if written == 0 {
                                    break;
                                }
                                self.tx_off += written;
                            }
                            if self.tx_off == self.tx_buf.len() {
                                self.tx_buf.clear();
                                self.tx_off = 0;
                            }
                            while tls.wants_write() {
                                match tls.write_tls(&mut self.stream) {
                                    Ok(0) => break,
                                    Ok(_) => {}
                                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                                    Err(e) => return Err(e.into()),
                                }
                            }
                        }
                        match tls.reader().read(dst) {
                            Ok(n) if n > 0 => return Ok(Some(n)),
                            Ok(_) => continue,
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                                return Ok(Some(0));
                            }
                            Err(e) => return Err(e.into()),
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        match tls.reader().read(dst) {
                            Ok(n) if n > 0 => return Ok(Some(n)),
                            Ok(_) => return Ok(None),
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                                return Ok(Some(0));
                            }
                            Err(e) => return Err(e.into()),
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
        }

        loop {
            match self.stream.read(dst) {
                Ok(n) => return Ok(Some(n)),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }
}

/// Decoded HTTP/1.1 response status and streaming framing headers.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct HttpHead {
    pub status: u16,
    pub chunked: bool,
    pub content_length: Option<u64>,
    pub retry_after_s: Option<u64>,
}

/// Parses an HTTP/1.1 response header block ending at `\r\n\r\n`, returning `(head, body_start_offset)`.
pub fn try_parse_http_head(buf: &[u8]) -> Result<Option<(HttpHead, usize)>> {
    let Some(end_off) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        if buf.len() > 16 * 1024 {
            return Err(Error::Protocol(
                "HTTP response headers exceed 16 KiB".into(),
            ));
        }
        return Ok(None);
    };
    let head_bytes = &buf[..end_off];
    let head_str = std::str::from_utf8(head_bytes)
        .map_err(|_| Error::Protocol("non-UTF8 HTTP response headers".into()))?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| Error::Protocol("missing HTTP status line".into()))?;
    let mut parts = status_line.split_whitespace();
    let proto = parts.next().unwrap_or("");
    if !proto.starts_with("HTTP/1.") {
        return Err(Error::Protocol(format!(
            "unexpected status line {status_line:?}"
        )));
    }
    let status: u16 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Error::Protocol(format!("invalid HTTP status {status_line:?}")))?;

    let mut chunked = false;
    let mut content_length = None;
    let mut retry_after_s = None;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            let v = val.trim();
            if name.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            } else if name.eq_ignore_ascii_case("content-length") {
                content_length = v.parse::<u64>().ok();
            } else if name.eq_ignore_ascii_case("retry-after") {
                retry_after_s = v.parse::<u64>().ok();
            }
        }
    }
    Ok(Some((
        HttpHead {
            status,
            chunked,
            content_length,
            retry_after_s,
        },
        end_off + 4,
    )))
}

/// Incremental HTTP/1.1 transfer-encoding=chunked / content-length body decoder.
#[derive(Debug)]
pub struct BodyDecoder {
    mode: BodyMode,
    pending: Vec<u8>,
}

#[derive(Debug)]
enum BodyMode {
    ChunkSize,
    ChunkData(usize),
    ChunkCrLf,
    Done,
    ContentLength(u64),
    UntilEof,
}

impl BodyDecoder {
    #[must_use]
    pub fn from_head(head: HttpHead) -> Self {
        let mode = if head.chunked {
            BodyMode::ChunkSize
        } else if let Some(len) = head.content_length {
            if len == 0 {
                BodyMode::Done
            } else {
                BodyMode::ContentLength(len)
            }
        } else {
            BodyMode::UntilEof
        };
        Self {
            mode,
            pending: Vec::new(),
        }
    }

    #[must_use]
    pub fn is_done(&self) -> bool {
        matches!(self.mode, BodyMode::Done)
    }

    /// Feeds raw HTTP body bytes, passing decoded body slices into `on_bytes`.
    pub fn push(
        &mut self,
        data: &[u8],
        mut on_bytes: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        if matches!(self.mode, BodyMode::Done) || data.is_empty() {
            return Ok(());
        }
        match self.mode {
            BodyMode::UntilEof => on_bytes(data),
            BodyMode::ContentLength(ref mut rem) => {
                let take = ((*rem).min(data.len() as u64)) as usize;
                on_bytes(&data[..take])?;
                *rem -= take as u64;
                if *rem == 0 {
                    self.mode = BodyMode::Done;
                }
                Ok(())
            }
            BodyMode::Done => Ok(()),
            BodyMode::ChunkSize | BodyMode::ChunkData(_) | BodyMode::ChunkCrLf => {
                self.pending.extend_from_slice(data);
                self.drain_chunks(&mut on_bytes)
            }
        }
    }

    fn drain_chunks(&mut self, on_bytes: &mut impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let mut consumed = 0usize;
        loop {
            let rem = &self.pending[consumed..];
            match self.mode {
                BodyMode::ChunkSize => {
                    let Some(eol) = rem.windows(2).position(|w| w == b"\r\n") else {
                        break;
                    };
                    let line = std::str::from_utf8(&rem[..eol])
                        .map_err(|_| Error::Protocol("invalid chunk header".into()))?;
                    let hex = line.split(';').next().unwrap_or("").trim();
                    let size = usize::from_str_radix(hex, 16)
                        .map_err(|_| Error::Protocol(format!("bad chunk size {hex:?}")))?;
                    consumed += eol + 2;
                    if size == 0 {
                        self.mode = BodyMode::Done;
                        break;
                    }
                    self.mode = BodyMode::ChunkData(size);
                }
                BodyMode::ChunkData(need) => {
                    if rem.is_empty() {
                        break;
                    }
                    let take = rem.len().min(need);
                    on_bytes(&rem[..take])?;
                    consumed += take;
                    if take == need {
                        self.mode = BodyMode::ChunkCrLf;
                    } else {
                        self.mode = BodyMode::ChunkData(need - take);
                    }
                }
                BodyMode::ChunkCrLf => {
                    if rem.len() < 2 {
                        break;
                    }
                    if &rem[..2] != b"\r\n" {
                        return Err(Error::Protocol("missing CRLF after chunk".into()));
                    }
                    consumed += 2;
                    self.mode = BodyMode::ChunkSize;
                }
                BodyMode::Done | BodyMode::ContentLength(_) | BodyMode::UntilEof => break,
            }
        }
        if consumed > 0 {
            self.pending.drain(..consumed);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_url_parses_paths_and_ports() {
        let ds = BaseUrl::parse("https://api.deepseek.com").unwrap();
        assert!(ds.https);
        assert_eq!(ds.port, 443);
        assert_eq!(ds.host_header(), "api.deepseek.com");
        assert_eq!(ds.chat_path(), "/chat/completions");

        let local = BaseUrl::parse("http://127.0.0.1:8080/proxy/v1/").unwrap();
        assert!(!local.https);
        assert_eq!(local.port, 8080);
        assert_eq!(local.host_header(), "127.0.0.1:8080");
        assert_eq!(local.chat_path(), "/proxy/v1/chat/completions");
    }

    #[test]
    fn chunked_decoder_handles_split_chunks() {
        let head = try_parse_http_head(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nRetry-After: 3\r\n\r\n5\r\nhello\r\n",
        )
        .unwrap()
        .unwrap();
        assert_eq!(head.0.status, 200);
        assert_eq!(head.0.retry_after_s, Some(3));
        assert!(head.0.chunked);

        let mut dec = BodyDecoder::from_head(head.0);
        let mut out = Vec::new();
        for b in b"5\r\nhe".iter().chain(b"llo\r\n6\r\n world\r\n0\r\n\r\n") {
            dec.push(std::slice::from_ref(b), |s| {
                out.extend_from_slice(s);
                Ok(())
            })
            .unwrap();
        }
        assert!(dec.is_done());
        assert_eq!(out, b"hello world");
    }
}
