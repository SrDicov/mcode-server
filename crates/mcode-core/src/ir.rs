//! Zero-alloc intermediate representation (`MessageBlock` / `Span`) rendered by adapters.
//!
//! All text slices are stored as `(off, len)` byte spans into the turn's UTF-8 buffer
//! so `mcode-core` needs no heap allocation to describe structured assistant output.

/// UTF-8 byte range inside an external backing slice.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct SpanRange {
    pub off: u32,
    pub len: u32,
}

impl SpanRange {
    /// Empty zero-length range at offset `0`.
    pub const EMPTY: Self = Self { off: 0, len: 0 };

    /// Constructs a range from `(off, len)`. Callers encoding untrusted offsets must use
    /// [`SpanRange::try_new`] or validate with [`SpanRange::resolve`].
    #[must_use]
    pub const fn new(off: u32, len: u32) -> Self {
        Self { off, len }
    }

    /// Constructs a range only if `off..off+len` lies within `buf` on valid UTF-8 boundaries.
    #[must_use]
    pub fn try_new(buf: &[u8], off: usize, len: usize) -> Option<Self> {
        let end = off.checked_add(len)?;
        let bytes = buf.get(off..end)?;
        core::str::from_utf8(bytes).ok()?;
        Some(Self {
            off: u32::try_from(off).ok()?,
            len: u32::try_from(len).ok()?,
        })
    }

    /// Resolves this range inside `buf`, returning `None` if out of bounds or invalid UTF-8.
    #[must_use]
    pub fn resolve<'a>(&self, buf: &'a [u8]) -> Option<&'a str> {
        let start = self.off as usize;
        let end = start.checked_add(self.len as usize)?;
        let bytes = buf.get(start..end)?;
        core::str::from_utf8(bytes).ok()
    }
}

/// Logical block category emitted by the daemon for adapter-specific rendering.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum BlockKind {
    Text,
    Reasoning,
    Code { lang: SpanRange },
    ToolStatus { ok: bool },
    Notice,
}

/// Inline span formatting inside a `MessageBlock`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SpanKind {
    Plain,
    Bold,
    Italic,
    CodeInline,
    Link { url: SpanRange },
}

/// One formatted inline run inside a block.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Span {
    pub kind: SpanKind,
    pub text: SpanRange,
}

/// One logical output block referencing spans in a caller-owned slice.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct MessageBlock<'a> {
    pub kind: BlockKind,
    pub spans: &'a [Span],
}

impl<'a> MessageBlock<'a> {
    /// Validates that all referenced byte spans resolve inside `buf` as valid UTF-8.
    #[must_use]
    pub fn validate(&self, buf: &[u8]) -> bool {
        if let BlockKind::Code { lang } = self.kind
            && lang.len > 0
            && lang.resolve(buf).is_none()
        {
            return false;
        }
        for sp in self.spans {
            if sp.text.resolve(buf).is_none() {
                return false;
            }
            if let SpanKind::Link { url } = sp.kind
                && url.resolve(buf).is_none()
            {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn span_range_bounds_and_utf8_checks() {
        let buf = "rust println!(\"😀\")".as_bytes();
        let lang = SpanRange::try_new(buf, 0, 4).unwrap();
        let code = SpanRange::try_new(buf, 5, 16).unwrap();
        assert_eq!(lang.resolve(buf), Some("rust"));
        assert_eq!(code.resolve(buf), Some("println!(\"😀\")"));
        assert_eq!(SpanRange::try_new(buf, 0, 0), Some(SpanRange::EMPTY));
        assert_eq!(SpanRange::EMPTY.resolve(b""), Some(""));
        assert_eq!(SpanRange::try_new(buf, 100, 1), None);
        assert_eq!(SpanRange::try_new(buf, usize::MAX, 1), None);
        // Mid-codepoint split inside 4-byte emoji must fail UTF-8 boundary check.
        assert_eq!(SpanRange::try_new(buf, 15, 2), None);
        assert_eq!(SpanRange::new(100, 1).resolve(buf), None);
        assert_eq!(SpanRange::new(u32::MAX, 1).resolve(buf), None);
    }

    #[test]
    fn message_block_validate_rejects_bad_offsets() {
        let buf = b"rusthi";
        let good = [Span {
            kind: SpanKind::Plain,
            text: SpanRange::try_new(buf, 4, 2).unwrap(),
        }];
        let bad_span = [Span {
            kind: SpanKind::Plain,
            text: SpanRange::new(4, 10),
        }];
        let bad_link = [Span {
            kind: SpanKind::Link {
                url: SpanRange::new(50, 2),
            },
            text: SpanRange::try_new(buf, 4, 2).unwrap(),
        }];

        assert!(
            MessageBlock {
                kind: BlockKind::Code {
                    lang: SpanRange::try_new(buf, 0, 4).unwrap(),
                },
                spans: &good,
            }
            .validate(buf)
        );
        assert!(
            !MessageBlock {
                kind: BlockKind::Code {
                    lang: SpanRange::new(99, 2),
                },
                spans: &good,
            }
            .validate(buf)
        );
        assert!(
            !MessageBlock {
                kind: BlockKind::Text,
                spans: &bad_span,
            }
            .validate(buf)
        );
        assert!(
            !MessageBlock {
                kind: BlockKind::Text,
                spans: &bad_link,
            }
            .validate(buf)
        );
    }
}
