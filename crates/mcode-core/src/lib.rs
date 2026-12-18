//! `#![no_std]`, zero-alloc, `#![deny(unsafe_code)]` kernel contracts for M-Code-Server.
//!
//! Owns the POD state tables (`slot`), binary WAL header/CRC32C codec (`wal`),
//! push-based SSE & OpenAI-chat delta scanner (`sse`), capability matrix (`caps`),
//! message intermediate representation (`ir`), and `mcd/1` NDJSON protocol (`mcd`).

#![no_std]
#![deny(unsafe_code)]

#[cfg(test)]
extern crate std;

pub mod caps;
pub mod ir;
pub mod json_scan;
pub mod mcd;
pub mod model_caps;
pub mod providers;
pub mod slot;
pub mod sse;
pub mod wal;

use core::time::Duration;

/// Results at or below this size stay inline; larger payloads spill to `results/` and `memfd` + `SCM_RIGHTS`.
pub const INLINE_LIMIT: usize = 16 * 1024;
/// Disk budget for external tool results (FIFO eviction).
pub const RESULTS_BUDGET: u64 = 64 * 1024 * 1024;
/// Maximum SSE line and single event payload sizes.
pub const MAX_SSE_LINE: usize = 1 << 20;
pub const MAX_SSE_EVENT: usize = 1 << 20;
/// Maximum inline `mcd/1` JSON-line frame size before `memfd_create` + `SCM_RIGHTS`.
pub const MAX_MCD_LINE: usize = 64 * 1024;
/// Per-turn accumulation limit.
pub const MAX_TURN_BUF: usize = 4 << 20;
/// In-RAM transcript limit per session.
pub const MAX_HISTORY_BYTES: u64 = 16 << 20;
/// Default WAL compaction threshold for long-lived sessions (`MCODE_WAL_MAX_BYTES`).
pub const DEFAULT_WAL_MAX_BYTES: u64 = 64 * 1024 * 1024;
/// Hard cap on tool calls accumulated per assistant turn.
pub const MAX_TOOLS: u32 = 32;
/// Bounded per-session queued turns (no `IoSlot` reserved until active).
pub const MAX_QUEUE: usize = 4;
/// Active `turn_buf` retention window after `turn.done` for slow subscribers.
pub const TURN_BUF_TTL_MS: u64 = 60_000;
/// Default timeout for interactive `permissions.prompt` before fail-closed auto-deny.
pub const DEFAULT_PROMPT_TIMEOUT_S: u32 = 300;
/// Graceful drain window on `SIGTERM` before cancelling active turns.
pub const SHUTDOWN_DRAIN_MS: u64 = 5_000;

/// Transcript message role.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    User = 0,
    Assistant = 1,
    Tool = 2,
}

impl Role {
    /// Returns the canonical wire role string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Role::User => "user",
            Role::Assistant => "assistant",
            Role::Tool => "tool",
        }
    }

    /// Parses a canonical wire role name.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "user" => Some(Role::User),
            "assistant" => Some(Role::Assistant),
            "tool" => Some(Role::Tool),
            _ => None,
        }
    }
}

/// Token usage reported for a single provider request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub reasoning_tokens: u32,
    pub cache_hit: u32,
    pub cache_miss: u32,
}

/// Cumulative session counters exposed via `metrics.snapshot`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Metrics {
    pub context_tokens: u32,
    pub speed_tps: f64,
    pub in_tokens: u64,
    pub out_tokens: u64,
    pub cache_hit: u64,
    pub cache_miss: u64,
    pub cost_usd: f64,
}

/// Retry decision for pre-first-delta transient failures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retry {
    Never,
    After(Duration),
}

pub const BACKOFF_S: [u64; 6] = [1, 2, 4, 8, 16, 30];
pub const MAX_ATTEMPTS: u8 = 5;
/// `Retry-After` is honored up to this ceiling.
pub const MAX_RETRY_AFTER_S: u64 = 60;

/// Pure retry policy: retries only transient HTTP/connection failures before the first delta.
#[must_use]
pub fn retry_decision(
    status: Option<u16>,
    retry_after_s: Option<u64>,
    before_first_delta: bool,
    attempt: u8,
) -> Retry {
    if !before_first_delta || attempt >= MAX_ATTEMPTS {
        return Retry::Never;
    }
    let retryable = match status {
        None => true,
        Some(408 | 429) => true,
        Some(s) if (500..=599).contains(&s) => true,
        Some(_) => false,
    };
    if !retryable {
        return Retry::Never;
    }
    if let Some(s) = retry_after_s {
        return Retry::After(Duration::from_secs(s.min(MAX_RETRY_AFTER_S)));
    }
    Retry::After(Duration::from_secs(
        BACKOFF_S[(attempt as usize) % BACKOFF_S.len()],
    ))
}

/// Sequence of the last user entry: the only safe compaction boundary so tool pairs stay intact.
#[must_use]
pub fn turn_boundary<T>(
    items: &[T],
    role_of: impl Fn(&T) -> Role,
    seq_of: impl Fn(&T) -> u32,
) -> Option<u32> {
    items
        .iter()
        .rposition(|item| role_of(item) == Role::User)
        .map(|i| seq_of(&items[i]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_policy_matches_contract() {
        use Retry::*;
        let d = |n| After(Duration::from_secs(n));
        assert_eq!(retry_decision(Some(429), None, true, 0), d(1));
        assert_eq!(retry_decision(Some(429), Some(7), true, 3), d(7));
        assert_eq!(retry_decision(Some(500), None, true, 2), d(4));
        assert_eq!(retry_decision(None, None, true, 0), d(1));
        assert_eq!(retry_decision(Some(400), None, true, 0), Never);
        assert_eq!(retry_decision(Some(429), None, false, 0), Never);
        assert_eq!(retry_decision(Some(429), None, true, MAX_ATTEMPTS), Never);
        assert_eq!(retry_decision(Some(429), Some(u64::MAX), true, 0), d(60));
    }

    #[test]
    fn turn_boundary_preserves_tool_pairs() {
        let msgs = [
            (1u32, Role::User),
            (2, Role::Assistant),
            (3, Role::Tool),
            (4, Role::User),
            (5, Role::Assistant),
            (6, Role::Tool),
        ];
        assert_eq!(turn_boundary(&msgs, |m| m.1, |m| m.0), Some(4));
        assert_eq!(turn_boundary::<(u32, Role)>(&[], |m| m.1, |m| m.0), None);
    }
}
