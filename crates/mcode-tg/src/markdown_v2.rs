//! Render `MessageBlock` IR into Telegram MarkdownV2 and partition into `<= 4096` UTF-16 chunks.

#[cfg(test)]
use mcode_core::ir::{BlockKind, MessageBlock, SpanKind, SpanRange};

/// Telegram Bot API message ceiling in UTF-16 code units.
pub const TELEGRAM_MAX_UTF16: usize = 4096;

/// Owned block IR mirroring `mcode_core::ir::BlockKind` for streamed deltas.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Kind {
    Text,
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
        Kind::Text | Kind::Notice => {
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
            if max_units <= prefix_units + overhead {
                chunks.push(std::mem::take(&mut cur));
                cur.push_str(prefix);
                cur_units = prefix_units;
                has_content = false;
                continue;
            }
            let avail = max_units - cur_units;
            if avail <= overhead {
                chunks.push(std::mem::take(&mut cur));
                cur.push_str(prefix);
                cur_units = prefix_units;
                has_content = false;
                continue;
            }
            let budget = avail - overhead;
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
}
