//! Unified per-chat Bot API pacing, FNV-1a content hashing, and `429 Retry-After` backoff.

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Minimum separation between Bot API calls for the same chat (`sendMessage`,
/// `editMessageText`, `answerCallbackQuery`).
pub const MIN_BOT_INTERVAL: Duration = Duration::from_millis(1100);

/// FNV-1a 64-bit hash used to suppress edits that would render identical text.
#[must_use]
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Per-chat pacing ledger shared by all Bot API calls in an adapter process.
#[derive(Debug)]
pub struct Pacer {
    min_interval: Duration,
    next_allowed: HashMap<i64, Instant>,
}

impl Pacer {
    #[must_use]
    pub fn new(min_interval: Duration) -> Self {
        Self {
            min_interval,
            next_allowed: HashMap::new(),
        }
    }

    /// Time remaining before `chat` may issue another Bot API call.
    #[must_use]
    pub fn remaining(&self, chat: i64, now: Instant) -> Duration {
        self.next_allowed
            .get(&chat)
            .map_or(Duration::ZERO, |t| t.saturating_duration_since(now))
    }

    /// Records a completed call and enforces `max(min_interval, retry_after)`.
    pub fn note_call(&mut self, chat: i64, now: Instant, retry_after_s: Option<u64>) {
        let retry = Duration::from_secs(retry_after_s.unwrap_or(0));
        let wait = retry.max(self.min_interval);
        let next = now.checked_add(wait).unwrap_or(now + self.min_interval);
        self.next_allowed.insert(chat, next);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv1a64_known_vectors() {
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_ne!(fnv1a64(b"hello"), fnv1a64(b"hello "));
    }

    #[test]
    fn pacer_enforces_per_chat_interval_and_retry_after() {
        let t0 = Instant::now();
        let mut p = Pacer::new(MIN_BOT_INTERVAL);
        assert_eq!(p.remaining(7, t0), Duration::ZERO);
        p.note_call(7, t0, None);
        assert_eq!(p.remaining(7, t0), MIN_BOT_INTERVAL);
        assert_eq!(p.remaining(8, t0), Duration::ZERO, "other chats unaffected");
        assert_eq!(
            p.remaining(7, t0 + Duration::from_millis(500)),
            Duration::from_millis(600)
        );
        assert_eq!(p.remaining(7, t0 + Duration::from_secs(2)), Duration::ZERO);

        p.note_call(7, t0, Some(3));
        assert_eq!(p.remaining(7, t0), Duration::from_secs(3));
        p.note_call(7, t0, Some(0));
        assert_eq!(p.remaining(7, t0), MIN_BOT_INTERVAL);
        p.note_call(7, t0, Some(u64::MAX));
        assert!(p.remaining(7, t0) >= MIN_BOT_INTERVAL);
    }
}
