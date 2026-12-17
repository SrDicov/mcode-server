//! Declarative adapter capability matrix and message sizing units (`#![no_std]`).

/// Unit used to enforce `CapMatrix::max_message_size`.
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SizeUnit {
    Bytes = 0,
    Utf8Chars = 1,
    Utf16Units = 2,
}

impl SizeUnit {
    /// Returns the wire identifier used in `mcd/1` `hello`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            SizeUnit::Bytes => "bytes",
            SizeUnit::Utf8Chars => "utf8_chars",
            SizeUnit::Utf16Units => "utf16",
        }
    }

    /// Parses a wire `size_unit` name.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "bytes" => Some(SizeUnit::Bytes),
            "utf8_chars" => Some(SizeUnit::Utf8Chars),
            "utf16" => Some(SizeUnit::Utf16Units),
            _ => None,
        }
    }

    /// Measures `text` length according to this unit.
    #[must_use]
    pub fn measure(self, text: &str) -> usize {
        match self {
            SizeUnit::Bytes => text.len(),
            SizeUnit::Utf8Chars => text.chars().count(),
            SizeUnit::Utf16Units => text.chars().map(char::len_utf16).sum(),
        }
    }

    /// Splits `text` at the largest valid UTF-8 prefix that fits within `max_units`.
    /// If the very first character exceeds `max_units` (and `max_units > 0`), returns `("", text)`.
    #[must_use]
    pub fn split_prefix(self, text: &str, max_units: usize) -> (&str, &str) {
        if max_units == 0 {
            return ("", text);
        }
        let mut units = 0usize;
        let mut cut = 0usize;
        for (idx, ch) in text.char_indices() {
            let cost = match self {
                SizeUnit::Bytes => ch.len_utf8(),
                SizeUnit::Utf8Chars => 1,
                SizeUnit::Utf16Units => ch.len_utf16(),
            };
            if units + cost > max_units {
                cut = idx;
                return (&text[..cut], &text[cut..]);
            }
            units += cost;
            cut = idx + ch.len_utf8();
        }
        (&text[..cut], &text[cut..])
    }
}

/// Bitmask of media modalities an adapter or daemon supports.
#[repr(transparent)]
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct MediaMask(pub u8);

impl MediaMask {
    pub const NONE: Self = Self(0);
    pub const TEXT: Self = Self(1 << 0);
    pub const IMAGE: Self = Self(1 << 1);
    pub const PDF: Self = Self(1 << 2);
    pub const AUDIO: Self = Self(1 << 3);
    pub const FILE: Self = Self(1 << 4);

    /// Bitwise intersection of two masks.
    #[must_use]
    pub const fn intersect(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    /// Returns `true` when every bit in `required` is present in `self`.
    #[must_use]
    pub const fn contains(self, required: Self) -> bool {
        (self.0 & required.0) == required.0
    }
}

/// Capability matrix declared by an adapter in `hello` and negotiated by the daemon.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct CapMatrix {
    pub supports_edit: bool,
    pub edit_rate_hz: u16,
    pub max_message_size: u32,
    pub size_unit: SizeUnit,
    pub media_in: MediaMask,
    pub media_out: MediaMask,
    pub supports_interactive_prompt: bool,
}

impl CapMatrix {
    /// Baseline daemon-side ceiling before intersecting with an adapter's declaration.
    #[must_use]
    pub const fn daemon_default() -> Self {
        CapMatrix {
            supports_edit: true,
            edit_rate_hz: 0,
            max_message_size: u32::MAX,
            size_unit: SizeUnit::Bytes,
            media_in: MediaMask(MediaMask::IMAGE.0 | MediaMask::PDF.0 | MediaMask::AUDIO.0),
            media_out: MediaMask(MediaMask::TEXT.0 | MediaMask::IMAGE.0 | MediaMask::FILE.0),
            supports_interactive_prompt: true,
        }
    }

    /// Telegram adapter capability profile (`4096` UTF-16 code units, 1 Hz edit pacing).
    #[must_use]
    pub const fn telegram() -> Self {
        CapMatrix {
            supports_edit: true,
            edit_rate_hz: 1,
            max_message_size: 4096,
            size_unit: SizeUnit::Utf16Units,
            media_in: MediaMask(MediaMask::IMAGE.0 | MediaMask::PDF.0 | MediaMask::AUDIO.0),
            media_out: MediaMask(MediaMask::TEXT.0 | MediaMask::IMAGE.0 | MediaMask::FILE.0),
            supports_interactive_prompt: true,
        }
    }

    /// Intersects client and server capabilities conservatively without promising unsupported features.
    #[must_use]
    pub const fn negotiate(client: Self, server: Self) -> Self {
        let supports_edit = client.supports_edit && server.supports_edit;
        let edit_rate_hz = if !supports_edit {
            0
        } else if client.edit_rate_hz == 0 {
            server.edit_rate_hz
        } else if server.edit_rate_hz == 0 || client.edit_rate_hz < server.edit_rate_hz {
            client.edit_rate_hz
        } else {
            server.edit_rate_hz
        };
        let max_message_size = if client.max_message_size < server.max_message_size {
            client.max_message_size
        } else {
            server.max_message_size
        };
        CapMatrix {
            supports_edit,
            edit_rate_hz,
            max_message_size,
            size_unit: client.size_unit,
            media_in: client.media_in.intersect(server.media_in),
            media_out: client.media_out.intersect(server.media_out),
            supports_interactive_prompt: client.supports_interactive_prompt
                && server.supports_interactive_prompt,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utf16_counts_surrogate_pairs_accurately() {
        // '😀' is 4 UTF-8 bytes, 1 UTF-8 char, and 2 UTF-16 code units.
        let s = "a😀b";
        assert_eq!(SizeUnit::Bytes.measure(s), 6);
        assert_eq!(SizeUnit::Utf8Chars.measure(s), 3);
        assert_eq!(SizeUnit::Utf16Units.measure(s), 4);

        let (head, tail) = SizeUnit::Utf16Units.split_prefix(s, 3);
        assert_eq!(head, "a😀");
        assert_eq!(tail, "b");

        let (head2, tail2) = SizeUnit::Utf16Units.split_prefix(s, 2);
        assert_eq!(head2, "a");
        assert_eq!(tail2, "😀b");
    }

    #[test]
    fn negotiate_degrades_conservatively() {
        let mut client = CapMatrix::telegram();
        client.supports_edit = false;
        let server = CapMatrix {
            media_in: MediaMask::IMAGE,
            ..CapMatrix::daemon_default()
        };
        let negotiated = CapMatrix::negotiate(client, server);
        assert!(!negotiated.supports_edit);
        assert_eq!(negotiated.edit_rate_hz, 0);
        assert_eq!(negotiated.max_message_size, 4096);
        assert_eq!(negotiated.size_unit, SizeUnit::Utf16Units);
        assert_eq!(negotiated.media_in, MediaMask::IMAGE);
    }
}
