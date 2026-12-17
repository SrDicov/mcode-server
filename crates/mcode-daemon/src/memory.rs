//! Runtime memory inspection (`/proc/self/smaps_rollup`), lazy mmap-backed `IoSlot`
//! pool (`0 B` cold boot, max 2 warm retained), and lazy diagnostic `LogRing`.

use std::collections::VecDeque;
use std::io::Write;
use std::ptr::NonNull;
use std::time::{SystemTime, UNIX_EPOCH};

/// Per-active-turn I/O scratch size (~80 KiB): 16 KiB SSE line, 16 KiB SSE data,
/// 16 KiB socket staging, 32 KiB turn delta output buffer (overflow spills/streams cleanly).
pub const IO_SLOT_BYTES: usize = 80 * 1024;
const MAX_WARM_IOSLOTS: usize = 2;
const LOG_RING_CAP: usize = 512;
const LOG_ENTRY_MAX: usize = 256;

/// Memory breakdown from `/proc/self/smaps_rollup` in KiB (`USS = Private_Clean + Private_Dirty`).
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct MemStats {
    pub rss_kb: u64,
    pub pss_kb: u64,
    pub uss_kb: u64,
}

/// Reads `/proc/self/smaps_rollup`, returning zeroed counts if unavailable.
#[must_use]
pub fn read_smaps_rollup() -> MemStats {
    let Ok(txt) = std::fs::read_to_string("/proc/self/smaps_rollup") else {
        return MemStats::default();
    };
    parse_smaps_rollup(&txt)
}

#[must_use]
pub fn parse_smaps_rollup(txt: &str) -> MemStats {
    let mut rss_kb = 0u64;
    let mut pss_kb = 0u64;
    let mut priv_clean = 0u64;
    let mut priv_dirty = 0u64;
    for line in txt.lines() {
        let mut parts = line.split_whitespace();
        let Some(k) = parts.next() else { continue };
        let Some(v) = parts.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        match k {
            "Rss:" => rss_kb = v,
            "Pss:" => pss_kb = v,
            "Private_Clean:" => priv_clean = v,
            "Private_Dirty:" => priv_dirty = v,
            _ => {}
        }
    }
    MemStats {
        rss_kb,
        pss_kb,
        uss_kb: priv_clean + priv_dirty,
    }
}

/// Layout inside one 80 KiB `IoSlot`: fixed non-overlapping regions inside an anonymous `mmap`.
pub struct IoSlot {
    ptr: NonNull<u8>,
}

// `mcode-daemon` is single-threaded, so keeping Send avoids friction in tests.
// SAFETY: `IoSlot` exclusively owns its anonymous mmap allocation.
unsafe impl Send for IoSlot {}

impl Drop for IoSlot {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` came from `mmap` of length `IO_SLOT_BYTES` and has not been unmapped.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), IO_SLOT_BYTES);
        }
    }
}

impl IoSlot {
    /// Allocates one anonymous `80 KiB` zero-initialized slot via `mmap`.
    pub fn alloc() -> std::io::Result<Self> {
        // SAFETY: standard anonymous private mapping of `IO_SLOT_BYTES`.
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                IO_SLOT_BYTES,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        let ptr = NonNull::new(raw.cast::<u8>())
            .ok_or_else(|| std::io::Error::other("mmap returned null"))?;
        Ok(Self { ptr })
    }

    /// Mutable view over the full `80 KiB` mapping (`[0..16K]` rx, `[16K..32K]` line, `[32K..48K]` data, `[48K..80K]` turn_buf).
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: exclusively owned `IO_SLOT_BYTES` mapping valid until `Drop`.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), IO_SLOT_BYTES) }
    }

    /// Splits the slot into `(http_rx, sse_line, sse_data, turn_stage)` slices.
    pub fn split_regions(&mut self) -> (&mut [u8], &mut [u8], &mut [u8], &mut [u8]) {
        let all = self.as_mut_slice();
        let (rx, rest) = all.split_at_mut(16 * 1024);
        let (line, rest) = rest.split_at_mut(16 * 1024);
        let (data, turn_stage) = rest.split_at_mut(16 * 1024);
        (rx, line, data, turn_stage)
    }
}

/// Hybrid lazy `IoSlot` pool: `0 B` at cold boot, retains up to `MAX_WARM_IOSLOTS = 2`
/// (`160 KiB`) after release, and unmaps excess slots immediately.
#[derive(Default)]
pub struct IoSlotPool {
    warm: Vec<IoSlot>,
}

impl IoSlotPool {
    /// Creates an empty pool (`0 B` mapped).
    #[must_use]
    pub const fn new() -> Self {
        Self { warm: Vec::new() }
    }

    /// Takes a warm slot or maps a fresh `80 KiB` anonymous slot.
    pub fn acquire(&mut self) -> std::io::Result<IoSlot> {
        match self.warm.pop() {
            Some(s) => Ok(s),
            None => IoSlot::alloc(),
        }
    }

    /// Returns a slot to the warm cache, unmapping immediately if `warm.len() >= 2`.
    pub fn release(&mut self, slot: IoSlot) {
        if self.warm.len() < MAX_WARM_IOSLOTS {
            self.warm.push(slot);
        } else {
            drop(slot);
        }
    }

    /// Number of cached warm slots currently retained.
    #[cfg(test)]
    #[must_use]
    pub fn warm_len(&self) -> usize {
        self.warm.len()
    }
}

/// One structured diagnostic log entry stored lazily for `logs.tail`.
#[derive(Clone, Debug)]
pub struct LogEntry {
    pub seq: u64,
    pub ts_ms: u64,
    pub level: &'static str,
    pub session_id: u64,
    pub msg: String,
}

/// Structured `stderr` logger with a lazy `512 × 256 B` (`<= 128 KiB`) ring buffer
/// allocated only on the first error or first `logs.tail` query.
#[derive(Default)]
pub struct DiagLog {
    next_seq: u64,
    ring: Option<VecDeque<LogEntry>>,
}

impl DiagLog {
    /// Creates an unallocated logger (`0 B` heap in cold idle).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next_seq: 1,
            ring: None,
        }
    }

    /// Ensures the lazy ring buffer is initialized (called on `logs.tail` or errors).
    pub fn ensure_init(&mut self) {
        if self.ring.is_none() {
            self.ring = Some(VecDeque::with_capacity(LOG_RING_CAP));
        }
    }

    /// Emits a structured line to `stderr` (`ts_ms level session_id msg`) and buffers errors lazily.
    pub fn log(&mut self, level: &'static str, session_id: u64, msg: &str) {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let _ = writeln!(std::io::stderr(), "{ts_ms} {level} s={session_id} {msg}");
        if level == "ERROR" || self.ring.is_some() {
            self.push_ring(ts_ms, level, session_id, msg);
        }
    }

    fn push_ring(&mut self, ts_ms: u64, level: &'static str, session_id: u64, msg: &str) {
        self.ensure_init();
        let Some(ring) = &mut self.ring else { return };
        if ring.len() >= LOG_RING_CAP {
            ring.pop_front();
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        let clipped: String = msg.chars().take(LOG_ENTRY_MAX).collect();
        ring.push_back(LogEntry {
            seq,
            ts_ms,
            level,
            session_id,
            msg: clipped,
        });
    }

    /// Returns buffered log entries with `seq > since_seq`, capped at `limit`.
    pub fn tail(&mut self, since_seq: u64, limit: usize) -> Vec<LogEntry> {
        self.ensure_init();
        let Some(ring) = &self.ring else {
            return Vec::new();
        };
        ring.iter()
            .filter(|e| e.seq > since_seq)
            .take(limit)
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smaps_rollup_parses_uss_and_rss() {
        let sample = "\
00400000-00600000 ---p 00000000 00:00 0                                  [rollup]\n\
Rss:                1400 kB\n\
Pss:                1320 kB\n\
Private_Clean:       600 kB\n\
Private_Dirty:       420 kB\n";
        let m = parse_smaps_rollup(sample);
        assert_eq!(m.rss_kb, 1400);
        assert_eq!(m.pss_kb, 1320);
        assert_eq!(m.uss_kb, 1020);
    }

    #[test]
    fn ioslot_pool_starts_empty_and_caps_warm_at_two() {
        let mut pool = IoSlotPool::new();
        assert_eq!(pool.warm_len(), 0);
        let mut s1 = pool.acquire().unwrap();
        s1.as_mut_slice()[0] = 7;
        let s2 = pool.acquire().unwrap();
        let s3 = pool.acquire().unwrap();
        pool.release(s1);
        pool.release(s2);
        pool.release(s3);
        assert_eq!(pool.warm_len(), 2);
    }

    #[test]
    fn diag_log_initializes_lazily_on_error_or_tail() {
        let mut log = DiagLog::new();
        log.log("INFO", 0, "boot");
        assert!(log.ring.is_none(), "INFO must not allocate ring buffer");
        log.log("ERROR", 9, "tls handshake failed");
        assert!(log.ring.is_some());
        let items = log.tail(0, 10);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].session_id, 9);
    }
}
