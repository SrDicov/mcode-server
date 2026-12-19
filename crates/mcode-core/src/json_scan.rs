//! Zero-alloc RFC-8259 JSON byte cursor and string escaper/unescaper (`#![no_std]`).

const MAX_JSON_DEPTH: usize = 32;

/// Errors returned by the zero-alloc JSON cursor or fixed buffer writer.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum JsonError {
    UnexpectedEof,
    Syntax,
    InvalidEscape,
    InvalidUtf8,
    NumberOverflow,
    TooDeep,
    BufferFull,
}

/// Fixed-slice writer used to serialize SSE payloads and `mcd/1` lines without allocation.
pub struct FixedBuf<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> FixedBuf<'a> {
    /// Creates a writer backed by `buf`.
    #[must_use]
    pub fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Bytes written so far.
    #[must_use]
    pub fn len(&self) -> usize {
        self.pos
    }

    /// Returns true if nothing has been written.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pos == 0
    }

    /// Returns the written slice so far.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..self.pos]
    }

    /// Appends one byte.
    pub fn push(&mut self, b: u8) -> Result<(), JsonError> {
        let slot = self.buf.get_mut(self.pos).ok_or(JsonError::BufferFull)?;
        *slot = b;
        self.pos += 1;
        Ok(())
    }

    /// Appends raw bytes.
    pub fn write_bytes(&mut self, data: &[u8]) -> Result<(), JsonError> {
        let end = self
            .pos
            .checked_add(data.len())
            .ok_or(JsonError::BufferFull)?;
        let dst = self
            .buf
            .get_mut(self.pos..end)
            .ok_or(JsonError::BufferFull)?;
        dst.copy_from_slice(data);
        self.pos = end;
        Ok(())
    }

    /// Formats an unsigned 64-bit integer in decimal.
    pub fn write_u64(&mut self, mut n: u64) -> Result<(), JsonError> {
        let mut tmp = [0u8; 20];
        let mut i = tmp.len();
        loop {
            i -= 1;
            tmp[i] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        self.write_bytes(&tmp[i..])
    }

    /// Formats `bool` as `true` or `false`.
    pub fn write_bool(&mut self, v: bool) -> Result<(), JsonError> {
        self.write_bytes(if v { b"true" } else { b"false" })
    }

    /// Formats a non-negative finite `f64` with fixed decimal precision (`decimals` in `1..=6`).
    pub fn write_fixed_f64(&mut self, val: f64, decimals: u8) -> Result<(), JsonError> {
        if !val.is_finite() || val <= 0.0 {
            return self.write_bytes(b"0.0");
        }
        let scale: u64 = match decimals {
            1 => 10,
            2 => 100,
            3 => 1_000,
            4 => 10_000,
            5 => 100_000,
            _ => 1_000_000,
        };
        let d = decimals.clamp(1, 6);
        let scaled = (val * (scale as f64) + 0.5) as u64;
        self.write_u64(scaled / scale)?;
        self.push(b'.')?;
        let mut frac = scaled % scale;
        let mut div = scale / 10;
        for _ in 0..d {
            self.push(b'0' + (frac / div) as u8)?;
            frac %= div;
            if div > 1 {
                div /= 10;
            }
        }
        Ok(())
    }

    /// Writes `s` as a quoted JSON string with full control-char escaping.
    pub fn write_json_str(&mut self, s: &str) -> Result<(), JsonError> {
        self.push(b'"')?;
        for &b in s.as_bytes() {
            match b {
                b'"' => self.write_bytes(b"\\\"")?,
                b'\\' => self.write_bytes(b"\\\\")?,
                b'\n' => self.write_bytes(b"\\n")?,
                b'\r' => self.write_bytes(b"\\r")?,
                b'\t' => self.write_bytes(b"\\t")?,
                0x08 => self.write_bytes(b"\\b")?,
                0x0c => self.write_bytes(b"\\f")?,
                b if b < 0x20 => {
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    self.write_bytes(b"\\u00")?;
                    self.push(HEX[(b >> 4) as usize])?;
                    self.push(HEX[(b & 0xf) as usize])?;
                }
                b => self.push(b)?,
            }
        }
        self.push(b'"')
    }
}

/// Raw JSON string slice (without enclosing quotes) capable of zero-alloc unescaping.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct JsonStr<'a> {
    pub raw: &'a [u8],
}

impl<'a> JsonStr<'a> {
    /// Returns `true` if the raw string has no escape sequences and equals `target` directly.
    #[must_use]
    pub fn eq_plain(&self, target: &str) -> bool {
        !self.raw.contains(&b'\\') && self.raw == target.as_bytes()
    }

    /// Returns `Some(&str)` without copying when the JSON string contains no `\` escapes.
    #[must_use]
    pub fn as_unescaped_str(&self) -> Option<&'a str> {
        if self.raw.contains(&b'\\') {
            return None;
        }
        core::str::from_utf8(self.raw).ok()
    }

    /// Unescapes the JSON string into `out`, returning the UTF-8 `&str` slice written.
    pub fn unescape_into<'b>(&self, out: &'b mut [u8]) -> Result<&'b str, JsonError> {
        let len = self.unescape_bytes(out)?;
        core::str::from_utf8(&out[..len]).map_err(|_| JsonError::InvalidUtf8)
    }

    /// Unescapes the JSON string into `out`, returning byte length written.
    pub fn unescape_bytes(&self, out: &mut [u8]) -> Result<usize, JsonError> {
        let mut w = FixedBuf::new(out);
        let mut i = 0usize;
        while i < self.raw.len() {
            let b = self.raw[i];
            if b < 0x20 {
                return Err(JsonError::Syntax);
            }
            if b != b'\\' {
                w.push(b)?;
                i += 1;
                continue;
            }
            i += 1;
            let esc = *self.raw.get(i).ok_or(JsonError::InvalidEscape)?;
            i += 1;
            match esc {
                b'"' => w.push(b'"')?,
                b'\\' => w.push(b'\\')?,
                b'/' => w.push(b'/')?,
                b'b' => w.push(0x08)?,
                b'f' => w.push(0x0c)?,
                b'n' => w.push(b'\n')?,
                b'r' => w.push(b'\r')?,
                b't' => w.push(b'\t')?,
                b'u' => {
                    let hi = parse_hex4(self.raw.get(i..i + 4).ok_or(JsonError::InvalidEscape)?)?;
                    i += 4;
                    let code = if (0xD800..=0xDBFF).contains(&hi) {
                        if self.raw.get(i..i + 2) != Some(b"\\u") {
                            return Err(JsonError::InvalidEscape);
                        }
                        i += 2;
                        let lo =
                            parse_hex4(self.raw.get(i..i + 4).ok_or(JsonError::InvalidEscape)?)?;
                        i += 4;
                        if !(0xDC00..=0xDFFF).contains(&lo) {
                            return Err(JsonError::InvalidEscape);
                        }
                        0x10000 + ((u32::from(hi - 0xD800)) << 10) + u32::from(lo - 0xDC00)
                    } else if (0xDC00..=0xDFFF).contains(&hi) {
                        return Err(JsonError::InvalidEscape);
                    } else {
                        u32::from(hi)
                    };
                    let ch = char::from_u32(code).ok_or(JsonError::InvalidEscape)?;
                    let mut utf8 = [0u8; 4];
                    let s = ch.encode_utf8(&mut utf8);
                    w.write_bytes(s.as_bytes())?;
                }
                _ => return Err(JsonError::InvalidEscape),
            }
        }
        Ok(w.len())
    }
}

fn parse_hex4(bytes: &[u8]) -> Result<u16, JsonError> {
    if bytes.len() != 4 {
        return Err(JsonError::InvalidEscape);
    }
    let mut val = 0u16;
    for &b in bytes {
        let d = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            b'A'..=b'F' => b - b'A' + 10,
            _ => return Err(JsonError::InvalidEscape),
        };
        val = (val << 4) | u16::from(d);
    }
    Ok(val)
}

/// Borrowed RFC-8259 cursor over a byte slice.
pub struct JsonCursor<'a> {
    input: &'a [u8],
    pos: usize,
}

impl<'a> JsonCursor<'a> {
    /// Creates a cursor at byte 0 of `input`.
    #[must_use]
    pub const fn new(input: &'a [u8]) -> Self {
        Self { input, pos: 0 }
    }

    /// Skips JSON whitespace (`' '`, `'\t'`, `'\n'`, `'\r'`).
    pub fn skip_ws(&mut self) {
        while let Some(&b) = self.input.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    /// Peeks the next non-whitespace byte without advancing past it.
    pub fn peek(&mut self) -> Option<u8> {
        self.skip_ws();
        self.input.get(self.pos).copied()
    }

    /// Ensures only trailing whitespace remains.
    pub fn expect_eof(&mut self) -> Result<(), JsonError> {
        self.skip_ws();
        if self.pos == self.input.len() {
            Ok(())
        } else {
            Err(JsonError::Syntax)
        }
    }

    /// Consumes a specific delimiter after skipping leading whitespace.
    pub fn expect_byte(&mut self, want: u8) -> Result<(), JsonError> {
        let got = self.peek().ok_or(JsonError::UnexpectedEof)?;
        if got != want {
            return Err(JsonError::Syntax);
        }
        self.pos += 1;
        Ok(())
    }

    /// Consumes `null` if present. Returns `true` if `null` was consumed.
    pub fn try_null(&mut self) -> bool {
        self.skip_ws();
        if self.input[self.pos..].starts_with(b"null")
            && self
                .input
                .get(self.pos + 4)
                .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        {
            self.pos += 4;
            true
        } else {
            false
        }
    }

    /// Reads a JSON string token and returns its raw unquoted interior.
    pub fn next_str(&mut self) -> Result<JsonStr<'a>, JsonError> {
        self.expect_byte(b'"')?;
        let start = self.pos;
        while let Some(&b) = self.input.get(self.pos) {
            if b < 0x20 {
                return Err(JsonError::Syntax);
            }
            if b == b'"' {
                let raw = &self.input[start..self.pos];
                core::str::from_utf8(raw).map_err(|_| JsonError::InvalidUtf8)?;
                self.pos += 1;
                return Ok(JsonStr { raw });
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = *self.input.get(self.pos).ok_or(JsonError::InvalidEscape)?;
                self.pos += 1;
                match esc {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                    b'u' => {
                        let hi = parse_hex4(
                            self.input
                                .get(self.pos..self.pos + 4)
                                .ok_or(JsonError::InvalidEscape)?,
                        )?;
                        self.pos += 4;
                        if (0xD800..=0xDBFF).contains(&hi) {
                            if self.input.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                return Err(JsonError::InvalidEscape);
                            }
                            self.pos += 2;
                            let lo = parse_hex4(
                                self.input
                                    .get(self.pos..self.pos + 4)
                                    .ok_or(JsonError::InvalidEscape)?,
                            )?;
                            self.pos += 4;
                            if !(0xDC00..=0xDFFF).contains(&lo) {
                                return Err(JsonError::InvalidEscape);
                            }
                        } else if (0xDC00..=0xDFFF).contains(&hi) {
                            return Err(JsonError::InvalidEscape);
                        }
                    }
                    _ => return Err(JsonError::InvalidEscape),
                }
                continue;
            }
            self.pos += 1;
        }
        Err(JsonError::UnexpectedEof)
    }

    /// Reads an optional string (`string | null`).
    pub fn next_opt_str(&mut self) -> Result<Option<JsonStr<'a>>, JsonError> {
        if self.try_null() {
            return Ok(None);
        }
        self.next_str().map(Some)
    }

    /// Reads a boolean token.
    pub fn next_bool(&mut self) -> Result<bool, JsonError> {
        self.skip_ws();
        let rest = &self.input[self.pos..];
        if rest.starts_with(b"true")
            && rest
                .get(4)
                .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        {
            self.pos += 4;
            Ok(true)
        } else if rest.starts_with(b"false")
            && rest
                .get(5)
                .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        {
            self.pos += 5;
            Ok(false)
        } else {
            Err(JsonError::Syntax)
        }
    }

    /// Reads an unsigned 64-bit integer token.
    pub fn next_u64(&mut self) -> Result<u64, JsonError> {
        self.skip_ws();
        let start = self.pos;
        let first = *self.input.get(self.pos).ok_or(JsonError::UnexpectedEof)?;
        if !first.is_ascii_digit() {
            return Err(JsonError::Syntax);
        }
        if first == b'0' {
            self.pos += 1;
            if self.input.get(self.pos).is_some_and(u8::is_ascii_digit) {
                return Err(JsonError::Syntax);
            }
            return Ok(0);
        }
        let mut val = 0u64;
        while let Some(&b) = self.input.get(self.pos) {
            if !b.is_ascii_digit() {
                break;
            }
            val = val
                .checked_mul(10)
                .and_then(|v| v.checked_add(u64::from(b - b'0')))
                .ok_or(JsonError::NumberOverflow)?;
            self.pos += 1;
        }
        if self.pos == start {
            return Err(JsonError::Syntax);
        }
        Ok(val)
    }

    /// Reads an unsigned 32-bit integer token.
    pub fn next_u32(&mut self) -> Result<u32, JsonError> {
        u32::try_from(self.next_u64()?).map_err(|_| JsonError::NumberOverflow)
    }

    /// Captures any complete JSON value (`{...}`, `[...]`, string, literal, number) as a raw slice.
    pub fn capture_raw_value(&mut self) -> Result<&'a [u8], JsonError> {
        self.skip_ws();
        let start = self.pos;
        self.skip_value()?;
        Ok(&self.input[start..self.pos])
    }

    /// Iterates key-value pairs of one JSON object, invoking `on_field` positioned at each value.
    pub fn for_each_object_field(
        &mut self,
        mut on_field: impl FnMut(&str, &mut Self) -> Result<(), JsonError>,
    ) -> Result<(), JsonError> {
        self.expect_byte(b'{')?;
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(());
        }
        let mut key_buf = [0u8; 64];
        loop {
            let key_raw = self.next_str()?;
            self.expect_byte(b':')?;
            let before = self.pos;
            let key = match key_raw.as_unescaped_str() {
                Some(s) => s,
                None => key_raw.unescape_into(&mut key_buf)?,
            };
            on_field(key, self)?;
            // If the callback did not consume the field value, skip it cleanly.
            if self.pos == before {
                self.skip_value()?;
            }
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(_) => return Err(JsonError::Syntax),
                None => return Err(JsonError::UnexpectedEof),
            }
        }
    }

    /// Iterates elements of one JSON array, invoking `on_elem` positioned at each element.
    pub fn for_each_array_elem(
        &mut self,
        mut on_elem: impl FnMut(usize, &mut Self) -> Result<(), JsonError>,
    ) -> Result<(), JsonError> {
        self.expect_byte(b'[')?;
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(());
        }
        let mut idx = 0usize;
        loop {
            let before = self.pos;
            on_elem(idx, self)?;
            if self.pos == before {
                self.skip_value()?;
            }
            idx += 1;
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(_) => return Err(JsonError::Syntax),
                None => return Err(JsonError::UnexpectedEof),
            }
        }
    }

    /// Skips one complete JSON value iteratively with bounded nesting depth.
    pub fn skip_value(&mut self) -> Result<(), JsonError> {
        let mut depth = 0usize;
        let mut obj_mask = 0u32;
        loop {
            match self.peek().ok_or(JsonError::UnexpectedEof)? {
                b'{' | b'[' => {
                    if depth >= MAX_JSON_DEPTH {
                        return Err(JsonError::TooDeep);
                    }
                    let open = self.input[self.pos];
                    self.pos += 1;
                    let is_obj = open == b'{';
                    if is_obj {
                        obj_mask |= 1u32 << depth;
                    } else {
                        obj_mask &= !(1u32 << depth);
                    }
                    depth += 1;
                    let close = if is_obj { b'}' } else { b']' };
                    if self.peek() == Some(close) {
                        self.pos += 1;
                        depth -= 1;
                        if depth == 0 {
                            return Ok(());
                        }
                        if !self.advance_container_sep(&mut depth, obj_mask)? {
                            return Ok(());
                        }
                        continue;
                    }
                    if is_obj {
                        let _ = self.next_str()?;
                        self.expect_byte(b':')?;
                    }
                }
                _ => {
                    self.skip_primitive()?;
                    if depth == 0 {
                        return Ok(());
                    }
                    if !self.advance_container_sep(&mut depth, obj_mask)? {
                        return Ok(());
                    }
                }
            }
        }
    }

    fn advance_container_sep(
        &mut self,
        depth: &mut usize,
        obj_mask: u32,
    ) -> Result<bool, JsonError> {
        while *depth > 0 {
            let expected_close = if (obj_mask & (1u32 << (*depth - 1))) != 0 {
                b'}'
            } else {
                b']'
            };
            match self.peek().ok_or(JsonError::UnexpectedEof)? {
                b',' => {
                    self.pos += 1;
                    if expected_close == b'}' {
                        let _ = self.next_str()?;
                        self.expect_byte(b':')?;
                    }
                    return Ok(true);
                }
                b if b == expected_close => {
                    self.pos += 1;
                    *depth -= 1;
                }
                _ => return Err(JsonError::Syntax),
            }
        }
        Ok(false)
    }

    fn skip_primitive(&mut self) -> Result<(), JsonError> {
        match self.peek().ok_or(JsonError::UnexpectedEof)? {
            b'"' => {
                let _ = self.next_str()?;
                Ok(())
            }
            b't' => {
                if self.input[self.pos..].starts_with(b"true") {
                    self.pos += 4;
                    Ok(())
                } else {
                    Err(JsonError::Syntax)
                }
            }
            b'f' => {
                if self.input[self.pos..].starts_with(b"false") {
                    self.pos += 5;
                    Ok(())
                } else {
                    Err(JsonError::Syntax)
                }
            }
            b'n' => {
                if self.input[self.pos..].starts_with(b"null") {
                    self.pos += 4;
                    Ok(())
                } else {
                    Err(JsonError::Syntax)
                }
            }
            b'-' | b'0'..=b'9' => {
                if self.input[self.pos] == b'-' {
                    self.pos += 1;
                }
                let first = *self.input.get(self.pos).ok_or(JsonError::Syntax)?;
                if !first.is_ascii_digit() {
                    return Err(JsonError::Syntax);
                }
                if first == b'0' {
                    self.pos += 1;
                    if self.input.get(self.pos).is_some_and(u8::is_ascii_digit) {
                        return Err(JsonError::Syntax);
                    }
                } else {
                    while self.input.get(self.pos).is_some_and(u8::is_ascii_digit) {
                        self.pos += 1;
                    }
                }
                if self.input.get(self.pos) == Some(&b'.') {
                    self.pos += 1;
                    if !self.input.get(self.pos).is_some_and(u8::is_ascii_digit) {
                        return Err(JsonError::Syntax);
                    }
                    while self.input.get(self.pos).is_some_and(u8::is_ascii_digit) {
                        self.pos += 1;
                    }
                }
                if matches!(self.input.get(self.pos), Some(b'e' | b'E')) {
                    self.pos += 1;
                    if matches!(self.input.get(self.pos), Some(b'+' | b'-')) {
                        self.pos += 1;
                    }
                    if !self.input.get(self.pos).is_some_and(u8::is_ascii_digit) {
                        return Err(JsonError::Syntax);
                    }
                    while self.input.get(self.pos).is_some_and(u8::is_ascii_digit) {
                        self.pos += 1;
                    }
                }
                Ok(())
            }
            _ => Err(JsonError::Syntax),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unescape_surrogate_pairs_and_standard_escapes() {
        let mut out = [0u8; 64];
        let s = JsonStr {
            raw: br#"\"\\\/\b\f\n\r\t\u0041\uD83D\uDE00"#,
        };
        assert_eq!(s.unescape_into(&mut out).unwrap(), "\"\\/\x08\x0c\n\r\tA😀");
    }

    #[test]
    fn unescape_rejects_lone_and_malformed_surrogates() {
        let mut out = [0u8; 32];
        for bad in [
            br"\uD800".as_slice(),
            br"\uDC00".as_slice(),
            br"\uD800\u0041".as_slice(),
            br"\uD800x".as_slice(),
            br"\uZZZZ".as_slice(),
        ] {
            let s = JsonStr { raw: bad };
            assert_eq!(s.unescape_into(&mut out), Err(JsonError::InvalidEscape));
        }
    }

    #[test]
    fn skip_value_enforces_max_json_depth() {
        let mut ok = [0u8; 64];
        ok[..32].fill(b'[');
        ok[32..].fill(b']');
        let mut cur = JsonCursor::new(&ok);
        cur.skip_value().unwrap();
        cur.expect_eof().unwrap();

        let mut deep = [0u8; 66];
        deep[..33].fill(b'[');
        deep[33..].fill(b']');
        let mut cur_deep = JsonCursor::new(&deep);
        assert_eq!(cur_deep.skip_value(), Err(JsonError::TooDeep));
    }

    #[test]
    fn skip_value_rejects_invalid_escapes_and_leading_zero_numbers() {
        for bad in [
            br#""\q""#.as_slice(),
            br#""\u12""#.as_slice(),
            br#""\uZZZZ""#.as_slice(),
            br#""\uD800""#.as_slice(),
            br#""\uDC00""#.as_slice(),
            br#""\uD800\u0041""#.as_slice(),
            b"01",
            b"-01",
            b"1e",
            b".5",
        ] {
            let mut cur = JsonCursor::new(bad);
            assert!(cur.skip_value().is_err(), "{bad:?}");
        }
        for good in [
            br#""\u0041""#.as_slice(),
            br#""\uD83D\uDE00""#.as_slice(),
            br#""a\nb""#.as_slice(),
            b"0",
            b"-0.5e+10",
        ] {
            let mut cur = JsonCursor::new(good);
            cur.skip_value().unwrap();
            cur.expect_eof().unwrap();
        }
    }

    #[test]
    #[ignore = "heavy 1M-iteration adversarial JSON cursor fuzz check; run with --ignored"]
    fn fuzz_json_cursor_1m() {
        let mut rng = 0xA076_1D64_78BD_642Fu64;
        let mut buf = [0u8; 64];
        let alphabet = br#"{"a":[1,true,false,null,"\u0041\uD83D\uDE00",-1.2e3],}"#;
        for _ in 0..1_000_000u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let len = (rng as usize) % buf.len();
            for b in &mut buf[..len] {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                *b = alphabet[((rng >> 32) as usize) % alphabet.len()];
            }
            let mut cur = JsonCursor::new(&buf[..len]);
            let _ = cur.skip_value();
        }
    }
}
