//! Render `MessageBlock` IR into Telegram MarkdownV2 and partition into `<= 4096` UTF-16 chunks.

#[cfg(test)]
use mcode_core::ir::{BlockKind, MessageBlock, SpanKind, SpanRange};

/// Telegram Bot API message ceiling in UTF-16 code units.
pub const TELEGRAM_MAX_UTF16: usize = 4096;

/// Owned block IR mirroring `mcode_core::ir::BlockKind` for streamed deltas.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Kind {
    Text,
    Heading,
    Reasoning,
    Notice,
    ToolStatus { ok: bool },
    Code { lang: Option<String> },
}

/// Owned inline span style mirroring `mcode_core::ir::SpanKind`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SpanStyle {
    Plain,
    Bold,
    Italic,
    CodeInline,
    Link { url: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Span {
    pub style: SpanStyle,
    pub text: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Block {
    pub kind: Kind,
    pub spans: Vec<Span>,
}

impl Block {
    /// Builds an owned block from the zero-alloc core IR plus its backing buffer.
    #[cfg(test)]
    #[must_use]
    pub fn from_ir(block: &MessageBlock<'_>, backing: &[u8]) -> Self {
        let text = |r: SpanRange| r.resolve(backing).unwrap_or("").to_string();
        let kind = match block.kind {
            BlockKind::Text => Kind::Text,
            BlockKind::Reasoning => Kind::Reasoning,
            BlockKind::Notice => Kind::Notice,
            BlockKind::ToolStatus { ok } => Kind::ToolStatus { ok },
            BlockKind::Code { lang } => Kind::Code {
                lang: if lang.len == 0 {
                    None
                } else {
                    Some(text(lang))
                },
            },
        };
        let spans = block
            .spans
            .iter()
            .map(|sp| Span {
                style: match sp.kind {
                    SpanKind::Plain => SpanStyle::Plain,
                    SpanKind::Bold => SpanStyle::Bold,
                    SpanKind::Italic => SpanStyle::Italic,
                    SpanKind::CodeInline => SpanStyle::CodeInline,
                    SpanKind::Link { url } => SpanStyle::Link { url: text(url) },
                },
                text: text(sp.text),
            })
            .collect();
        Self { kind, spans }
    }

    /// Convenience constructor for plain rendered notices/errors.
    #[must_use]
    pub fn plain(text: impl Into<String>) -> Self {
        Self {
            kind: Kind::Text,
            spans: vec![Span {
                style: SpanStyle::Plain,
                text: text.into(),
            }],
        }
    }
}

#[derive(Copy, Clone)]
enum Esc {
    Md,
    Code,
    Url,
}

fn is_special(ch: char, esc: Esc) -> bool {
    match esc {
        Esc::Md => {
            ch == '\\'
                || matches!(
                    ch,
                    '_' | '*'
                        | '['
                        | ']'
                        | '('
                        | ')'
                        | '~'
                        | '`'
                        | '>'
                        | '#'
                        | '+'
                        | '-'
                        | '='
                        | '|'
                        | '{'
                        | '}'
                        | '.'
                        | '!'
                )
        }
        Esc::Code => ch == '\\' || ch == '`',
        Esc::Url => ch == '\\' || ch == '(' || ch == ')',
    }
}

fn push_escaped(out: &mut String, text: &str, esc: Esc) {
    for ch in text.chars() {
        if is_special(ch, esc) {
            out.push('\\');
        }
        out.push(ch);
    }
}

/// Returns MarkdownV2-escaped plain text.
#[cfg(test)]
#[must_use]
pub fn md_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    push_escaped(&mut out, text, Esc::Md);
    out
}

/// Number of UTF-16 code units in `s` (surrogate pairs count as 2).
#[must_use]
pub fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn split_prefix(text: &str, esc: Esc, max_units: usize) -> (&str, &str) {
    let mut units = 0usize;
    for (idx, ch) in text.char_indices() {
        let w = ch.len_utf16() + usize::from(is_special(ch, esc));
        if units + w > max_units {
            if idx == 0 {
                return ("", text);
            }
            return (&text[..idx], &text[idx..]);
        }
        units += w;
    }
    (text, "")
}

fn push_span(sp: &Span, out: &mut String) {
    match &sp.style {
        SpanStyle::Plain => push_escaped(out, &sp.text, Esc::Md),
        SpanStyle::Bold => {
            out.push('*');
            push_escaped(out, &sp.text, Esc::Md);
            out.push('*');
        }
        SpanStyle::Italic => {
            out.push('_');
            push_escaped(out, &sp.text, Esc::Md);
            out.push('_');
        }
        SpanStyle::CodeInline => {
            out.push('`');
            push_escaped(out, &sp.text, Esc::Code);
            out.push('`');
        }
        SpanStyle::Link { url } => {
            out.push('[');
            push_escaped(out, &sp.text, Esc::Md);
            out.push_str("](");
            push_escaped(out, url, Esc::Url);
            out.push(')');
        }
    }
}

fn sanitize_lang(lang: Option<&str>) -> String {
    lang.unwrap_or("")
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+' | '#' | '.'))
        .take(16)
        .collect()
}

/// Renders one block as self-contained (balanced) MarkdownV2.
#[must_use]
pub fn render_block(block: &Block) -> String {
    let mut out = String::new();
    match &block.kind {
        Kind::Code { lang } => {
            out.push_str("```");
            out.push_str(&sanitize_lang(lang.as_deref()));
            out.push('\n');
            for sp in &block.spans {
                push_escaped(&mut out, &sp.text, Esc::Code);
            }
            out.push_str("\n```");
        }
        Kind::ToolStatus { ok } => {
            out.push_str(if *ok { "✅" } else { "❌" });
            for sp in &block.spans {
                if !sp.text.is_empty() {
                    out.push(' ');
                    push_span(sp, &mut out);
                }
            }
        }
        Kind::Reasoning => {
            // Streamed reasoning deltas get merged into multiple plain spans; wrap
            // them in one italic entity. Adjacent `_a__b_` entities make Telegram
            // mis-parse `__` as underline and reject the message.
            let joined = block
                .spans
                .iter()
                .map(|sp| sp.text.as_str())
                .collect::<String>();
            if !joined.is_empty() {
                out.push('_');
                push_escaped(&mut out, &joined, Esc::Md);
                out.push('_');
            }
        }
        Kind::Text | Kind::Heading | Kind::Notice => {
            for sp in &block.spans {
                push_span(sp, &mut out);
            }
        }
    }
    out
}

fn escaped_units(text: &str, esc: Esc) -> usize {
    text.chars()
        .map(|ch| ch.len_utf16() + usize::from(is_special(ch, esc)))
        .sum()
}

fn split_oversized(block: &Block, max_units: usize, chunks: &mut Vec<String>) {
    if let Kind::Code { lang } = &block.kind {
        let lang_clean = sanitize_lang(lang.as_deref());
        let overhead = 8 + utf16_len(&lang_clean);
        let budget = max_units.saturating_sub(overhead).max(1);
        for sp in &block.spans {
            let mut rest = sp.text.as_str();
            while !rest.is_empty() {
                let (mut head, mut tail) = split_prefix(rest, Esc::Code, budget);
                if head.is_empty() {
                    // Only reachable for absurdly tiny `max_units`; keep progress.
                    let ch = rest.chars().next().expect("non-empty");
                    let end = ch.len_utf8();
                    head = &rest[..end];
                    tail = &rest[end..];
                }
                let piece = Block {
                    kind: Kind::Code {
                        lang: Some(lang_clean.clone()),
                    },
                    spans: vec![Span {
                        style: SpanStyle::Plain,
                        text: head.to_string(),
                    }],
                };
                chunks.push(render_block(&piece));
                rest = tail;
            }
        }
        return;
    }

    let (prefix, is_tool) = match &block.kind {
        Kind::ToolStatus { ok: true } => ("✅", true),
        Kind::ToolStatus { ok: false } => ("❌", true),
        _ => ("", false),
    };
    let reasoning = matches!(block.kind, Kind::Reasoning);
    let mut cur = String::from(prefix);
    let mut cur_units = utf16_len(prefix);
    let mut has_content = false;
    let joined_reasoning;
    let spans: &[Span] = if reasoning {
        joined_reasoning = vec![Span {
            style: SpanStyle::Plain,
            text: block
                .spans
                .iter()
                .map(|sp| sp.text.as_str())
                .collect::<String>(),
        }];
        &joined_reasoning
    } else {
        &block.spans
    };

    for sp in spans {
        let effective_style = if reasoning {
            SpanStyle::Italic
        } else {
            sp.style.clone()
        };
        if sp.text.is_empty() {
            let mut piece = String::new();
            push_span(
                &Span {
                    style: effective_style,
                    text: String::new(),
                },
                &mut piece,
            );
            if piece.is_empty() {
                continue;
            }
            if cur_units + utf16_len(&piece) > max_units && has_content {
                chunks.push(std::mem::take(&mut cur));
                cur.push_str(prefix);
                cur_units = utf16_len(prefix);
            }
            cur.push_str(&piece);
            cur_units += utf16_len(&piece);
            has_content = true;
            continue;
        }
        let mut style = effective_style;
        let mut overhead = match &style {
            SpanStyle::Plain => 0,
            SpanStyle::Bold | SpanStyle::Italic | SpanStyle::CodeInline => 2,
            SpanStyle::Link { url } => 4 + escaped_units(url, Esc::Url),
        } + usize::from(is_tool);
        if overhead >= max_units.saturating_sub(utf16_len(prefix)) {
            // A link/marker bigger than a whole message cannot stay balanced; degrade to
            // escaped plain text so the chunk bound still holds.
            style = SpanStyle::Plain;
            overhead = usize::from(is_tool);
        }
        let esc = match style {
            SpanStyle::CodeInline => Esc::Code,
            _ => Esc::Md,
        };
        let mut rest = sp.text.as_str();
        while !rest.is_empty() {
            let prefix_units = utf16_len(prefix);
            if (cur_units >= max_units || max_units <= prefix_units + overhead)
                && (has_content || cur_units > prefix_units)
            {
                chunks.push(std::mem::take(&mut cur));
                cur.push_str(prefix);
                cur_units = prefix_units;
                has_content = false;
                continue;
            }
            // Degenerate limit (no room and nothing buffered): fall through with
            // zero budget so the single-char fallback below still makes progress.
            let avail = max_units.saturating_sub(cur_units);
            let budget = avail.saturating_sub(overhead);
            let (head, tail) = split_prefix(rest, esc, budget);
            if head.is_empty() {
                if has_content || cur_units > prefix_units {
                    chunks.push(std::mem::take(&mut cur));
                    cur.push_str(prefix);
                    cur_units = prefix_units;
                    has_content = false;
                    continue;
                }
                // A single character cannot fit the current style even in a fresh chunk.
                // Production `max_units` (4096) never hits this; emit one plain char to
                // guarantee progress on degenerate limits.
                let ch = rest.chars().next().expect("non-empty");
                let end = ch.len_utf8();
                push_escaped(&mut cur, &rest[..end], Esc::Md);
                cur_units += escaped_units(&rest[..end], Esc::Md);
                has_content = true;
                rest = &rest[end..];
                if !rest.is_empty() {
                    chunks.push(std::mem::take(&mut cur));
                    cur.push_str(prefix);
                    cur_units = utf16_len(prefix);
                    has_content = false;
                }
                continue;
            }
            let mut piece = String::new();
            if is_tool {
                piece.push(' ');
            }
            push_span(
                &Span {
                    style: style.clone(),
                    text: head.to_string(),
                },
                &mut piece,
            );
            cur.push_str(&piece);
            cur_units += utf16_len(&piece);
            has_content = true;
            rest = tail;
            if !rest.is_empty() {
                chunks.push(std::mem::take(&mut cur));
                cur.push_str(prefix);
                cur_units = utf16_len(prefix);
                has_content = false;
            }
        }
    }
    if has_content {
        chunks.push(cur);
    }
}

/// Renders blocks to MarkdownV2 messages, each `<= max_units` UTF-16 units and balanced.
#[must_use]
pub fn render_chunks(blocks: &[Block], max_units: usize) -> Vec<String> {
    let mut chunks: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut cur_units = 0usize;

    for block in blocks {
        let rendered = render_block(block);
        if rendered.is_empty() {
            continue;
        }
        let ru = utf16_len(&rendered);
        if ru <= max_units {
            let sep = usize::from(!cur.is_empty()) * 2;
            if !cur.is_empty() && cur_units + sep + ru > max_units {
                chunks.push(std::mem::take(&mut cur));
                cur_units = 0;
            }
            if !cur.is_empty() {
                cur.push_str("\n\n");
                cur_units += 2;
            }
            cur.push_str(&rendered);
            cur_units += ru;
        } else {
            if !cur.is_empty() {
                chunks.push(std::mem::take(&mut cur));
                cur_units = 0;
            }
            split_oversized(block, max_units, &mut chunks);
        }
    }
    if !cur.is_empty() {
        chunks.push(cur);
    }
    chunks
}

fn flush_plain(plain: &mut String, out: &mut Vec<Span>) {
    if !plain.is_empty() {
        out.push(Span {
            style: SpanStyle::Plain,
            text: std::mem::take(plain),
        });
    }
}

/// Drops inline markdown delimiters for text that is already inside a styled span.
fn clean_inline(s: &str) -> String {
    let mut out = String::new();
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                if let Some(next) = chars.next() {
                    out.push(next);
                }
            }
            '`' => {}
            _ => out.push(ch),
        }
    }
    out.trim().to_string()
}

fn parse_link(s: &str) -> Option<(&str, &str, usize)> {
    let rest = s.strip_prefix('[')?;
    let close = rest.find("](")?;
    let label = &rest[..close];
    let after = &rest[close + 2..];
    let end = after.find(')')?;
    let url = after[..end].trim();
    if url.starts_with("http://") || url.starts_with("https://") {
        Some((label, url, 1 + close + 2 + end + 1))
    } else {
        None
    }
}

fn parse_inline_into(text: &str, out: &mut Vec<Span>) {
    let mut plain = String::new();
    let mut i = 0usize;
    while i < text.len() {
        let ch = text[i..].chars().next().expect("in bounds");
        if ch == '\\' {
            let next = text[i + 1..].chars().next();
            if let Some(next_ch) = next.filter(|c| c.is_ascii_punctuation()) {
                plain.push(next_ch);
                i += 1 + next_ch.len_utf8();
            } else {
                plain.push('\\');
                i += 1;
            }
            continue;
        }
        if ch == '`' {
            if let Some(rel) = text[i + 1..].find('`') {
                let inner = &text[i + 1..i + 1 + rel];
                if !inner.is_empty() && !inner.contains('\n') {
                    flush_plain(&mut plain, out);
                    out.push(Span {
                        style: SpanStyle::CodeInline,
                        text: inner.to_string(),
                    });
                    i += rel + 2;
                    continue;
                }
            }
            plain.push('`');
            i += 1;
            continue;
        }
        if ch == '*' || ch == '_' {
            let marker_len = if text[i..].starts_with("**") || text[i..].starts_with("__") {
                2
            } else {
                1
            };
            let marker = &text[i..i + marker_len];
            let inner_start = i + marker_len;
            if let Some(rel) = text[inner_start..].find(marker) {
                let inner = &text[inner_start..inner_start + rel];
                let clean = clean_inline(inner);
                if !inner.is_empty()
                    && !inner.contains('\n')
                    && !inner.starts_with(char::is_whitespace)
                    && !inner.ends_with(char::is_whitespace)
                    && !clean.is_empty()
                {
                    flush_plain(&mut plain, out);
                    out.push(Span {
                        style: if marker_len == 2 {
                            SpanStyle::Bold
                        } else {
                            SpanStyle::Italic
                        },
                        text: clean,
                    });
                    i = inner_start + rel + marker_len;
                    continue;
                }
            }
            plain.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if ch == '['
            && let Some((label, url, consumed)) = parse_link(&text[i..])
        {
            let clean = clean_inline(label);
            if !clean.is_empty() {
                flush_plain(&mut plain, out);
                out.push(Span {
                    style: SpanStyle::Link {
                        url: url.to_string(),
                    },
                    text: clean,
                });
                i += consumed;
                continue;
            }
        }
        plain.push(ch);
        i += ch.len_utf8();
    }
    flush_plain(&mut plain, out);
}

fn fence_marker(line: &str) -> Option<(char, usize, String)> {
    let t = line.trim_start();
    let ch = t.chars().next()?;
    if ch != '`' && ch != '~' {
        return None;
    }
    let count = t.chars().take_while(|c| *c == ch).count();
    if count < 3 {
        return None;
    }
    Some((ch, count, t[count..].trim().to_string()))
}

fn is_fence_close(line: &str, ch: char, count: usize) -> bool {
    let t = line.trim();
    t.chars().take_while(|c| *c == ch).count() >= count
        && t.chars().all(|c| c == ch || c.is_whitespace())
}

fn heading_text(line: &str) -> Option<&str> {
    let t = line.trim_start();
    let hashes = t.bytes().take_while(|b| *b == b'#').count();
    if (1..=6).contains(&hashes) && t[hashes..].starts_with(' ') {
        Some(t[hashes..].trim())
    } else {
        None
    }
}

fn is_hr(trimmed: &str) -> bool {
    let compact: String = trimmed.chars().filter(|c| !c.is_whitespace()).collect();
    compact.len() >= 3
        && compact.chars().all(|c| matches!(c, '-' | '*' | '_'))
        && compact
            .chars()
            .all(|c| c == compact.chars().next().unwrap())
}

fn table_separator(line: &str) -> bool {
    let t = line.trim();
    t.contains('|')
        && t.contains('-')
        && t.chars().all(|c| matches!(c, '|' | '-' | ':' | ' ' | '\t'))
}

fn split_table_row(line: &str) -> Vec<&str> {
    line.trim()
        .trim_matches('|')
        .split('|')
        .map(str::trim)
        .collect()
}

fn list_item_text(line: &str) -> Option<&str> {
    let t = line.trim_start();
    for marker in ["- ", "* ", "+ "] {
        if let Some(rest) = t.strip_prefix(marker)
            && !rest.trim().is_empty()
        {
            return Some(rest.trim());
        }
    }
    let digits = t.bytes().take_while(u8::is_ascii_digit).count();
    if digits > 0 && digits <= 3 {
        let rest = &t[digits..];
        if let Some(body) = rest.strip_prefix(". ").or_else(|| rest.strip_prefix(") "))
            && !body.trim().is_empty()
        {
            return Some(body.trim());
        }
    }
    None
}

fn push_text_line(spans: &mut Vec<Span>, line: &str, newline: bool) {
    if newline && !spans.is_empty() {
        spans.push(Span {
            style: SpanStyle::Plain,
            text: "\n".into(),
        });
    }
    parse_inline_into(line, spans);
}

fn parse_markdown(text: &str) -> Vec<Block> {
    let lines: Vec<&str> = text.split('\n').collect();
    let mut out: Vec<Block> = Vec::new();
    let mut spans: Vec<Span> = Vec::new();
    let flush = |out: &mut Vec<Block>, spans: &mut Vec<Span>| {
        if !spans.is_empty() {
            out.push(Block {
                kind: Kind::Text,
                spans: std::mem::take(spans),
            });
        }
    };
    let mut i = 0usize;
    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        if let Some((fence_ch, fence_count, lang)) = fence_marker(line) {
            flush(&mut out, &mut spans);
            let mut code = Vec::new();
            i += 1;
            while i < lines.len() {
                if is_fence_close(lines[i], fence_ch, fence_count) {
                    i += 1;
                    break;
                }
                code.push(lines[i]);
                i += 1;
            }
            out.push(Block {
                kind: Kind::Code {
                    lang: (!lang.is_empty()).then_some(lang),
                },
                spans: vec![Span {
                    style: SpanStyle::Plain,
                    text: code.join("\n"),
                }],
            });
            continue;
        }
        if trimmed.contains('|')
            && i + 1 < lines.len()
            && table_separator(lines[i + 1])
            && !trimmed.is_empty()
        {
            flush(&mut out, &mut spans);
            let header = split_table_row(line);
            let mut rows = Vec::new();
            i += 2;
            while i < lines.len() && lines[i].contains('|') && !lines[i].trim().is_empty() {
                rows.push(split_table_row(lines[i]));
                i += 1;
            }
            let mut tspans: Vec<Span> = Vec::new();
            for (ci, cell) in header.iter().enumerate() {
                if ci > 0 {
                    tspans.push(Span {
                        style: SpanStyle::Plain,
                        text: " · ".into(),
                    });
                }
                let clean = clean_inline(cell);
                if !clean.is_empty() {
                    tspans.push(Span {
                        style: SpanStyle::Bold,
                        text: clean,
                    });
                }
            }
            for row in rows {
                if !tspans.is_empty() {
                    tspans.push(Span {
                        style: SpanStyle::Plain,
                        text: "\n".into(),
                    });
                }
                tspans.push(Span {
                    style: SpanStyle::Plain,
                    text: "• ".into(),
                });
                for (ci, cell) in row.iter().enumerate() {
                    if ci > 0 {
                        tspans.push(Span {
                            style: SpanStyle::Plain,
                            text: " — ".into(),
                        });
                    }
                    parse_inline_into(cell, &mut tspans);
                }
            }
            if !tspans.is_empty() {
                out.push(Block {
                    kind: Kind::Text,
                    spans: tspans,
                });
            }
            continue;
        }
        if let Some(heading) = heading_text(line) {
            flush(&mut out, &mut spans);
            let clean = clean_inline(heading);
            if !clean.is_empty() {
                out.push(Block {
                    kind: Kind::Heading,
                    spans: vec![Span {
                        style: SpanStyle::Bold,
                        text: clean,
                    }],
                });
            }
            i += 1;
            continue;
        }
        if is_hr(trimmed) {
            flush(&mut out, &mut spans);
            out.push(Block {
                kind: Kind::Text,
                spans: vec![Span {
                    style: SpanStyle::Plain,
                    text: "──────────".into(),
                }],
            });
            i += 1;
            continue;
        }
        if trimmed.starts_with('>') {
            flush(&mut out, &mut spans);
            let mut quote: Vec<Span> = Vec::new();
            while i < lines.len() && lines[i].trim_start().starts_with('>') {
                let body = lines[i]
                    .trim_start()
                    .strip_prefix('>')
                    .unwrap_or("")
                    .strip_prefix(' ')
                    .unwrap_or_else(|| lines[i].trim_start().strip_prefix('>').unwrap_or(""));
                if !quote.is_empty() {
                    quote.push(Span {
                        style: SpanStyle::Plain,
                        text: "\n".into(),
                    });
                }
                quote.push(Span {
                    style: SpanStyle::Plain,
                    text: "│ ".into(),
                });
                parse_inline_into(body.trim_end(), &mut quote);
                i += 1;
            }
            out.push(Block {
                kind: Kind::Text,
                spans: quote,
            });
            continue;
        }
        if let Some(item) = list_item_text(line) {
            flush(&mut out, &mut spans);
            let mut list: Vec<Span> = Vec::new();
            let mut first = true;
            while i < lines.len() {
                if let Some(item) = list_item_text(lines[i]) {
                    if !first {
                        list.push(Span {
                            style: SpanStyle::Plain,
                            text: "\n".into(),
                        });
                    }
                    first = false;
                    list.push(Span {
                        style: SpanStyle::Plain,
                        text: "• ".into(),
                    });
                    parse_inline_into(item, &mut list);
                    i += 1;
                } else if lines[i].starts_with("  ") && !lines[i].trim().is_empty() && !first {
                    list.push(Span {
                        style: SpanStyle::Plain,
                        text: "\n  ".into(),
                    });
                    parse_inline_into(lines[i].trim(), &mut list);
                    i += 1;
                } else {
                    break;
                }
            }
            if !list.is_empty() {
                out.push(Block {
                    kind: Kind::Text,
                    spans: list,
                });
            }
            let _ = item;
            continue;
        }
        if trimmed.is_empty() {
            flush(&mut out, &mut spans);
            i += 1;
            continue;
        }
        let newline = !spans.is_empty();
        push_text_line(&mut spans, line, newline);
        i += 1;
    }
    flush(&mut out, &mut spans);
    out
}

/// Parses model Markdown in `Text` blocks into Telegram MarkdownV2 chunks.
#[must_use]
pub fn render_markdown_chunks(blocks: &[Block], max_units: usize) -> Vec<String> {
    let mut parsed: Vec<Block> = Vec::new();
    for block in blocks {
        if block.kind == Kind::Text {
            let joined: String = block.spans.iter().map(|s| s.text.as_str()).collect();
            parsed.extend(parse_markdown(&joined));
        } else {
            parsed.push(block.clone());
        }
    }
    render_chunks(&parsed, max_units)
}

/// Renders the final answer only: drops reasoning and splits on heading sections.
#[must_use]
pub fn render_final_chunks(blocks: &[Block], max_units: usize) -> Vec<String> {
    let mut sections: Vec<Vec<Block>> = Vec::new();
    let mut current: Vec<Block> = Vec::new();
    let push_parsed =
        |parsed: Vec<Block>, sections: &mut Vec<Vec<Block>>, current: &mut Vec<Block>| {
            for block in parsed {
                if block.kind == Kind::Heading && !current.is_empty() {
                    sections.push(std::mem::take(current));
                }
                current.push(block);
            }
        };
    for block in blocks {
        match block.kind {
            Kind::Reasoning => {}
            Kind::Text => {
                let joined: String = block.spans.iter().map(|s| s.text.as_str()).collect();
                push_parsed(parse_markdown(&joined), &mut sections, &mut current);
            }
            Kind::Heading => {
                if !current.is_empty() {
                    sections.push(std::mem::take(&mut current));
                }
                current.push(block.clone());
            }
            _ => current.push(block.clone()),
        }
    }
    if !current.is_empty() {
        sections.push(current);
    }
    let mut out = Vec::new();
    for section in sections {
        out.extend(render_chunks(&section, max_units));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use mcode_core::ir::{Span as IrSpan, SpanKind, SpanRange};

    fn decode_md(s: &str) -> String {
        let mut out = String::new();
        let mut chars = s.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                out.push(chars.next().expect("dangling escape"));
            } else {
                out.push(c);
            }
        }
        out
    }

    fn assert_fully_escaped(s: &str) -> String {
        let mut out = String::new();
        let mut chars = s.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\' {
                let next = chars.next().expect("dangling backslash escape");
                assert!(
                    is_special(next, Esc::Md) || next == '\\',
                    "over-escaped {next:?}"
                );
                out.push(next);
            } else {
                assert!(
                    !is_special(c, Esc::Md),
                    "unescaped reserved char {c:?} in {s:?}"
                );
                out.push(c);
            }
        }
        out
    }

    #[test]
    fn markdown_rendercore_formats_bold_code_headings_and_tables() {
        let src = "# Título\n\nTexto con **negrita**, `code` y [link](https://e.test).\n\n| Métrica | Valor |\n|---|---|\n| CPU | **12%** |\n| RAM | 6 GiB |\n\n> Nota importante\n\n- uno\n- dos\n\n```rust\nlet x = **no parse**;\n```";
        let chunks = render_markdown_chunks(&[Block::plain(src)], TELEGRAM_MAX_UTF16);
        assert_eq!(chunks.len(), 1);
        let out = &chunks[0];
        assert!(out.contains("*Título*"), "{out}");
        assert!(out.contains("*negrita*"), "{out}");
        assert!(out.contains("`code`"), "{out}");
        assert!(out.contains("[link](https://e.test)"), "{out}");
        assert!(out.contains("*Métrica* · *Valor*"), "{out}");
        assert!(out.contains("• CPU — *12%*"), "{out}");
        assert!(out.contains("│ Nota importante"), "{out}");
        assert!(out.contains("• uno\n• dos"), "{out}");
        assert!(out.contains("```rust\nlet x = **no parse**;\n```"), "{out}");
        assert!(!out.contains("##"), "{out}");
        assert!(!out.contains("|---"), "{out}");
    }

    #[test]
    fn final_chunks_drop_reasoning_and_split_on_headings() {
        let blocks = vec![
            Block {
                kind: Kind::Reasoning,
                spans: vec![Span {
                    style: SpanStyle::Plain,
                    text: "pensamiento privado".into(),
                }],
            },
            Block::plain(
                "## CPU\n\nTexto de CPU.\n\n## Memoria\n\nTexto de memoria con **detalle**.",
            ),
        ];
        let chunks = render_final_chunks(&blocks, TELEGRAM_MAX_UTF16);
        assert_eq!(chunks.len(), 2, "{chunks:?}");
        assert!(chunks[0].contains("*CPU*") && chunks[0].contains("Texto de CPU"));
        assert!(!chunks[0].contains("Memoria"));
        assert!(chunks[1].contains("*Memoria*") && chunks[1].contains("*detalle*"));
        assert!(
            chunks
                .iter()
                .all(|c| !c.contains("pensamiento privado") && utf16_len(c) <= 4096)
        );

        let long = Block::plain("a".repeat(5000));
        let chunks = render_final_chunks(&[long], 2400);
        assert!(chunks.len() >= 3);
        assert!(chunks.iter().all(|c| utf16_len(c) <= 2400));
    }

    #[test]
    fn markdown_unclosed_fence_and_markers_stay_balanced_and_bounded() {
        let src = "```python\nprint(1)\n".to_string() + &"a".repeat(5000);
        let chunks = render_markdown_chunks(&[Block::plain(src)], 1000);
        assert!(chunks.len() >= 2);
        for c in &chunks {
            assert!(utf16_len(c) <= 1000, "chunk too big");
            if c.contains("```") {
                assert_eq!(c.matches("```").count(), 2, "unbalanced fence: {c}");
            }
        }
        let chunks = render_markdown_chunks(&[Block::plain("**sin cerrar")], 4096);
        assert_eq!(chunks, vec!["\\*\\*sin cerrar"]);
    }

    #[test]
    fn markdown_v2_escapes_adversarial_payloads_strictly() {
        let payload = "_*[]()~`>#+-=|{}.!\\_*\\\\. *bold* [x](https://evil) `code` 😀";
        let escaped = md_escape(payload);
        assert_eq!(assert_fully_escaped(&escaped), payload);
        assert_eq!(decode_md(&escaped), payload);

        // Inline code entities only escape backtick and backslash; other punctuation stays literal.
        let block = Block {
            kind: Kind::Text,
            spans: vec![
                Span {
                    style: SpanStyle::Bold,
                    text: "b*_[]".into(),
                },
                Span {
                    style: SpanStyle::Italic,
                    text: "i!.".into(),
                },
                Span {
                    style: SpanStyle::CodeInline,
                    text: "a*b_c`d\\e".into(),
                },
                Span {
                    style: SpanStyle::Link {
                        url: "https://e.test/a)b(c\\d".into(),
                    },
                    text: "l[i]n|k".into(),
                },
            ],
        };
        let rendered = render_block(&block);
        assert!(rendered.contains("*b\\*\\_\\[\\]*"));
        assert!(rendered.contains("_i\\!\\._"));
        assert!(rendered.contains("`a*b_c\\`d\\\\e`"));
        assert!(rendered.contains("(https://e.test/a\\)b\\(c\\\\d)"));
        // Fenced code escapes only backtick and backslash and sanitizes language tag.
        let code = Block {
            kind: Kind::Code {
                lang: Some("rust`x\n{}".into()),
            },
            spans: vec![Span {
                style: SpanStyle::Plain,
                text: "let x = `a\\b`; // _*".into(),
            }],
        };
        let cr = render_block(&code);
        assert!(cr.starts_with("```rustx\n"), "{cr}");
        assert!(cr.contains("let x = \\`a\\\\b\\`; // _*"), "{cr}");
    }

    #[test]
    fn adjacent_reasoning_spans_render_one_italic_entity() {
        let block = Block {
            kind: Kind::Reasoning,
            spans: vec![
                Span {
                    style: SpanStyle::Plain,
                    text: "pienso ".into(),
                },
                Span {
                    style: SpanStyle::Plain,
                    text: "y respondo ".into(),
                },
                Span {
                    style: SpanStyle::Plain,
                    text: "con calma".into(),
                },
            ],
        };
        let rendered = render_block(&block);
        assert_eq!(rendered, "_pienso y respondo con calma_");
        let oversized = Block {
            kind: Kind::Reasoning,
            spans: vec![
                Span {
                    style: SpanStyle::Plain,
                    text: "a".repeat(2500),
                },
                Span {
                    style: SpanStyle::Plain,
                    text: "b".repeat(2500),
                },
            ],
        };
        let chunks = render_chunks(&[oversized], 2000);
        assert!(chunks.len() >= 3);
        for c in &chunks {
            assert!(c.starts_with('_') && c.ends_with('_'));
            assert!(!c.contains("__"), "adjacent italic entities: {c}");
        }
    }

    #[test]
    fn utf16_chunks_boundaries_emoji_and_exact_limit() {
        assert_eq!(utf16_len("a😀b"), 4);
        let ascii = "a".repeat(5000);
        let chunks = render_chunks(&[Block::plain(ascii.clone())], TELEGRAM_MAX_UTF16);
        assert_eq!(chunks, vec!["a".repeat(4096), "a".repeat(904)]);
        assert_eq!(chunks.concat(), ascii);

        let emojis = "😀".repeat(3000);
        let chunks = render_chunks(&[Block::plain(emojis.clone())], TELEGRAM_MAX_UTF16);
        assert_eq!(chunks.len(), 2);
        for c in &chunks {
            let u = c.encode_utf16().count();
            assert!(u <= 4096 && u > 0, "bad chunk units {u}");
        }
        assert_eq!(utf16_len(&chunks[0]), 4096);
        assert_eq!(chunks.concat(), emojis);

        // 4095 'a' + emoji (2 units) = 4097 units: cannot cut the surrogate pair.
        let mixed = format!("{}😀", "a".repeat(4095));
        let chunks = render_chunks(&[Block::plain(mixed.clone())], TELEGRAM_MAX_UTF16);
        assert_eq!(chunks.len(), 2);
        assert_eq!(utf16_len(&chunks[0]), 4095);
        assert_eq!(chunks[1], "😀");
        assert_eq!(chunks.concat(), mixed);
    }

    #[test]
    fn utf16_boundary_across_adjacent_spans_with_emoji() {
        let b = Block {
            kind: Kind::Text,
            spans: vec![
                Span {
                    style: SpanStyle::Plain,
                    text: "a".repeat(4095),
                },
                Span {
                    style: SpanStyle::Plain,
                    text: "😀".into(),
                },
            ],
        };
        let chunks = render_chunks(&[b], TELEGRAM_MAX_UTF16);
        assert!(chunks.iter().all(|c| utf16_len(c) <= 4096), "{chunks:?}");
        assert_eq!(chunks.concat(), format!("{}😀", "a".repeat(4095)));
    }

    #[test]
    fn oversized_formatted_blocks_stay_balanced_and_bounded() {
        let bold = Block {
            kind: Kind::Text,
            spans: vec![Span {
                style: SpanStyle::Bold,
                text: "👨‍👩‍👧‍👦".repeat(1200),
            }],
        };
        let chunks = render_chunks(&[bold], TELEGRAM_MAX_UTF16);
        assert!(chunks.len() >= 2);
        for c in &chunks {
            assert!(utf16_len(c) <= 4096, "chunk too big: {}", utf16_len(c));
            assert!(c.starts_with('*') && c.ends_with('*'));
        }
        let code = Block {
            kind: Kind::Code {
                lang: Some("txt".into()),
            },
            spans: vec![Span {
                style: SpanStyle::Plain,
                text: "x".repeat(5000),
            }],
        };
        let chunks = render_chunks(&[code], TELEGRAM_MAX_UTF16);
        assert!(chunks.len() >= 2);
        for c in &chunks {
            assert!(utf16_len(c) <= 4096);
            assert!(c.starts_with("```txt\n") && c.ends_with("\n```"));
        }
    }

    #[test]
    fn many_streamed_spans_pack_into_full_chunks() {
        let block = Block {
            kind: Kind::Text,
            spans: (0..2000)
                .map(|_| Span {
                    style: SpanStyle::Plain,
                    text: "abcd".into(),
                })
                .collect(),
        };
        let chunks = render_chunks(&[block], TELEGRAM_MAX_UTF16);
        assert_eq!(
            chunks.len(),
            2,
            "small spans must pack, not emit one chunk each"
        );
        for c in &chunks {
            assert!(utf16_len(c) <= TELEGRAM_MAX_UTF16);
        }
        assert_eq!(chunks.concat(), "abcd".repeat(2000));
    }

    #[test]
    fn renders_core_message_block_ir() {
        let backing = b"rust let x = 1;";
        let spans = [
            IrSpan {
                kind: SpanKind::Bold,
                text: SpanRange::new(0, 4),
            },
            IrSpan {
                kind: SpanKind::Plain,
                text: SpanRange::new(4, 11),
            },
        ];
        let ir = MessageBlock {
            kind: BlockKind::Text,
            spans: &spans,
        };
        let owned = Block::from_ir(&ir, backing);
        assert_eq!(render_block(&owned), "*rust* let x \\= 1;");
    }

    #[test]
    fn markdown_chunks_degenerate_limit_does_not_underflow() {
        let chunks = render_markdown_chunks(&[Block::plain("**#**x")], 1);
        assert!(!chunks.is_empty());
        let two_spans = Block {
            kind: Kind::Text,
            spans: vec![
                Span {
                    style: SpanStyle::Plain,
                    text: "#".into(),
                },
                Span {
                    style: SpanStyle::Plain,
                    text: "x".into(),
                },
            ],
        };
        assert!(!render_chunks(&[two_spans], 1).is_empty());
    }

    #[test]
    fn render_chunks_never_panics_or_hangs_for_random_inputs() {
        let alphabet: &[&str] = &[
            "a",
            "Z",
            " ",
            "\n",
            "\t",
            "*",
            "**",
            "_",
            "`",
            "```",
            "~",
            "[",
            "]",
            "(",
            ")",
            "\\",
            "#",
            "|",
            "-",
            ">",
            "é",
            "ñ",
            "😀",
            "中",
            "https://x.y",
            "\"",
        ];
        let mut state: u64 = 0x9e3779b97f4a7c15;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        for _ in 0..500 {
            let mut s = String::new();
            for _ in 0..(next() % 24) {
                s.push_str(alphabet[next() % alphabet.len()]);
            }
            let kinds = [
                Kind::Text,
                Kind::ToolStatus { ok: true },
                Kind::ToolStatus { ok: false },
                Kind::Reasoning,
                Kind::Code {
                    lang: Some("rust".into()),
                },
            ];
            for kind in kinds {
                let block = Block {
                    kind,
                    spans: vec![Span {
                        style: SpanStyle::Plain,
                        text: s.clone(),
                    }],
                };
                for max in [0usize, 1, 2, 3, 7, 64, 4096] {
                    for chunk in render_chunks(std::slice::from_ref(&block), max) {
                        std::hint::black_box(utf16_len(&chunk));
                    }
                }
            }
        }
    }
}
