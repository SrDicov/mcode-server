//! Typed daemon errors mapped cleanly to `mcd/1` `ErrorCode`.

use core::fmt;
use mcode_core::mcd::ErrorCode;

/// Unified error type for `mcode-daemon`.
#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Json(serde_json::Error),
    Protocol(String),
    Session(String),
    Config(String),
    Cap { what: &'static str, limit: usize },
    Mcd(ErrorCode, String),
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// Maps this error to a stable `mcd/1` `ErrorCode`.
    #[must_use]
    pub fn code(&self) -> ErrorCode {
        match self {
            Error::Mcd(c, _) => *c,
            Error::Config(_) | Error::Cap { .. } => ErrorCode::BadRequest,
            Error::Session(msg) if msg.contains("no such session") => ErrorCode::NotFound,
            Error::Session(msg) if msg.contains("locked") => ErrorCode::Busy,
            Error::Io(e) if e.kind() == std::io::ErrorKind::NotFound => ErrorCode::NotFound,
            Error::Io(e) if e.kind() == std::io::ErrorKind::TimedOut => ErrorCode::Timeout,
            Error::Protocol(_) | Error::Json(_) => ErrorCode::Internal,
            Error::Session(_) | Error::Io(_) => ErrorCode::Internal,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "io: {e}"),
            Error::Json(e) => write!(f, "json: {e}"),
            Error::Protocol(m) => write!(f, "protocol: {m}"),
            Error::Session(m) => write!(f, "session: {m}"),
            Error::Config(m) => write!(f, "config: {m}"),
            Error::Cap { what, limit } => write!(f, "{what} exceeds {limit} bytes"),
            Error::Mcd(c, m) => write!(f, "{}: {m}", c.as_str()),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Json(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Json(e)
    }
}
