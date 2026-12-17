//! Fixed-size POD session and descriptor tables (`#![no_std]`, zero `unsafe`).
//!
//! All struct fields use explicit fixed widths (`u32`, `u64`, `i32`, `u16`, `u8`)
//! so layouts match across `x86_64` and `aarch64`.

pub const INVALID_IDX: u32 = u32::MAX;
pub const DEFAULT_MAX_SESSIONS: usize = 1024;
pub const MAX_FDS: usize = 8192;

/// Lifecycle state of an active or idle `SessionSlot`.
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SessionState {
    Idle = 0,
    Connect = 1,
    SendReq = 2,
    StreamSse = 3,
    WaitTool = 4,
    WaitApprove = 5,
    Drain = 6,
    Closed = 7,
}

/// Wire dialect for a session's upstream provider.
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ProviderKind {
    OpenAiChat = 0,
}

/// Cold session state: exactly 128 B (two 64 B cache lines), zero implicit padding.
#[repr(C, align(64))]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionSlot {
    pub session_id: u64,       // 0..8
    pub wal_lsn: u64,          // 8..16
    pub turn_seq: u64,         // 16..24
    pub last_activity_ns: u64, // 24..32
    pub generation: u32,       // 32..36, ABA guard
    pub http_fd: i32,          // 36..40, -1 when idle
    pub tool_pidfd: i32,       // 40..44, -1 when idle
    pub tool_stdout_fd: i32,   // 44..48
    pub tool_stderr_fd: i32,   // 48..52
    pub wal_fd: i32,           // 52..56
    pub cgroup_fd: i32,        // 56..60
    pub workdir_fd: i32,       // 60..64
    // cache-line boundary at byte 64
    pub arena_off: u32,              // 64..68
    pub arena_len: u32,              // 68..72
    pub io_slab_idx: u32,            // 72..76, INVALID_IDX when idle
    pub spill_memfd: i32,            // 76..80
    pub input_tokens: u32,           // 80..84
    pub output_tokens: u32,          // 84..88
    pub pending_tool_idx: u32,       // 88..92
    pub exit_status: i32,            // 92..96
    pub cap_mask: u32,               // 96..100
    pub flags: u16,                  // 100..102
    pub state: SessionState,         // 102..103
    pub provider_kind: ProviderKind, // 103..104
    pub _reserved: [u8; 24],         // 104..128
}

impl SessionSlot {
    /// Returns a zeroed idle slot with `-1` descriptors and `INVALID_IDX` I/O slab.
    #[must_use]
    pub const fn idle() -> Self {
        SessionSlot {
            session_id: 0,
            wal_lsn: 0,
            turn_seq: 0,
            last_activity_ns: 0,
            generation: 0,
            http_fd: -1,
            tool_pidfd: -1,
            tool_stdout_fd: -1,
            tool_stderr_fd: -1,
            wal_fd: -1,
            cgroup_fd: -1,
            workdir_fd: -1,
            arena_off: 0,
            arena_len: 0,
            io_slab_idx: INVALID_IDX,
            spill_memfd: -1,
            input_tokens: 0,
            output_tokens: 0,
            pending_tool_idx: 0,
            exit_status: 0,
            cap_mask: 0,
            flags: 0,
            state: SessionState::Idle,
            provider_kind: ProviderKind::OpenAiChat,
            _reserved: [0; 24],
        }
    }
}

/// Reactor descriptor role stored in `FdEntry`.
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum FdKind {
    Unused = 0,
    HttpSock = 1,
    ToolStdout = 2,
    ToolStderr = 3,
    ToolPidFd = 4,
    ControlSock = 5,
    ClientSock = 6,
    NotifyEventFd = 7,
}

/// Direct fd -> session entry: exactly 8 B (`8192` entries = `64 KiB`).
#[repr(C)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct FdEntry {
    pub session_idx: u16,
    pub kind: FdKind,
    pub _pad: u8,
    pub generation: u32,
}

impl FdEntry {
    /// Empty descriptor entry.
    #[must_use]
    pub const fn unused() -> Self {
        FdEntry {
            session_idx: 0,
            kind: FdKind::Unused,
            _pad: 0,
            generation: 0,
        }
    }
}

/// Fixed slab with an intrusive free list threaded through `io_slab_idx` and an
/// ABA `generation` guard paired with explicit `alive` state.
pub struct SessionSlab<const N: usize = DEFAULT_MAX_SESSIONS> {
    pub slots: [SessionSlot; N],
    free_head: u32,
    alive: [bool; N],
}

impl<const N: usize> Default for SessionSlab<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> SessionSlab<N> {
    /// Initializes `N` free slots chained through `io_slab_idx`.
    #[must_use]
    pub fn new() -> Self {
        const { assert!(N < u32::MAX as usize) };
        let mut slots = [SessionSlot::idle(); N];
        let mut i = 0;
        while i < N {
            slots[i].io_slab_idx = if i + 1 < N {
                (i + 1) as u32
            } else {
                INVALID_IDX
            };
            i += 1;
        }
        SessionSlab {
            slots,
            free_head: if N == 0 { INVALID_IDX } else { 0 },
            alive: [false; N],
        }
    }

    /// Allocates a free slot and resets all occupant fields while keeping `generation`.
    pub fn alloc(&mut self) -> Option<u32> {
        if self.free_head == INVALID_IDX {
            return None;
        }
        let idx = self.free_head;
        let slot = &mut self.slots[idx as usize];
        self.free_head = slot.io_slab_idx;
        *slot = SessionSlot {
            generation: slot.generation,
            ..SessionSlot::idle()
        };
        self.alive[idx as usize] = true;
        Some(idx)
    }

    /// Returns a live slot to the free list and bumps its ABA `generation`.
    /// Double-free or out-of-range indices are no-ops.
    pub fn free(&mut self, idx: u32) {
        let Some(slot) = self.slots.get_mut(idx as usize) else {
            return;
        };
        if !self.alive[idx as usize] {
            return;
        }
        slot.generation = slot.generation.wrapping_add(1);
        slot.io_slab_idx = self.free_head;
        slot.state = SessionState::Closed;
        self.free_head = idx;
        self.alive[idx as usize] = false;
    }

    /// Returns `true` only when `idx` is live and matches `generation`.
    #[must_use]
    pub fn validate(&self, idx: u32, generation: u32) -> bool {
        self.alive.get(idx as usize).copied().unwrap_or(false)
            && self.slots[idx as usize].generation == generation
    }

    /// Current generation counter of slot `idx`, if in bounds.
    #[must_use]
    pub fn generation(&self, idx: u32) -> Option<u32> {
        self.slots.get(idx as usize).map(|s| s.generation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::{align_of, offset_of, size_of};
    use std::vec::Vec;

    #[test]
    fn session_slot_layout() {
        assert_eq!(size_of::<SessionSlot>(), 128);
        assert_eq!(align_of::<SessionSlot>(), 64);
        assert_eq!(offset_of!(SessionSlot, session_id), 0);
        assert_eq!(offset_of!(SessionSlot, wal_lsn), 8);
        assert_eq!(offset_of!(SessionSlot, turn_seq), 16);
        assert_eq!(offset_of!(SessionSlot, last_activity_ns), 24);
        assert_eq!(offset_of!(SessionSlot, generation), 32);
        assert_eq!(offset_of!(SessionSlot, http_fd), 36);
        assert_eq!(offset_of!(SessionSlot, tool_pidfd), 40);
        assert_eq!(offset_of!(SessionSlot, tool_stdout_fd), 44);
        assert_eq!(offset_of!(SessionSlot, tool_stderr_fd), 48);
        assert_eq!(offset_of!(SessionSlot, wal_fd), 52);
        assert_eq!(offset_of!(SessionSlot, cgroup_fd), 56);
        assert_eq!(offset_of!(SessionSlot, workdir_fd), 60);
        assert_eq!(offset_of!(SessionSlot, arena_off), 64);
        assert_eq!(offset_of!(SessionSlot, arena_len), 68);
        assert_eq!(offset_of!(SessionSlot, io_slab_idx), 72);
        assert_eq!(offset_of!(SessionSlot, spill_memfd), 76);
        assert_eq!(offset_of!(SessionSlot, input_tokens), 80);
        assert_eq!(offset_of!(SessionSlot, output_tokens), 84);
        assert_eq!(offset_of!(SessionSlot, pending_tool_idx), 88);
        assert_eq!(offset_of!(SessionSlot, exit_status), 92);
        assert_eq!(offset_of!(SessionSlot, cap_mask), 96);
        assert_eq!(offset_of!(SessionSlot, flags), 100);
        assert_eq!(offset_of!(SessionSlot, state), 102);
        assert_eq!(offset_of!(SessionSlot, provider_kind), 103);
        assert_eq!(offset_of!(SessionSlot, _reserved), 104);
    }

    #[test]
    fn fd_entry_layout() {
        assert_eq!(size_of::<FdEntry>(), 8);
        assert_eq!(size_of::<[FdEntry; MAX_FDS]>(), 65_536);
        assert_eq!(offset_of!(FdEntry, session_idx), 0);
        assert_eq!(offset_of!(FdEntry, kind), 2);
        assert_eq!(offset_of!(FdEntry, generation), 4);
        assert_eq!(FdEntry::unused().kind, FdKind::Unused);
    }

    #[test]
    fn slab_alloc_free_rejects_free_slot_and_double_free() {
        let mut slab: SessionSlab<16> = SessionSlab::new();
        let a = slab.alloc().expect("first alloc");
        let ga = slab.generation(a).expect("generation");
        assert!(slab.validate(a, ga));

        slab.free(a);
        let g_after = slab.generation(a).expect("generation after free");
        assert_eq!(g_after, ga.wrapping_add(1));
        assert!(!slab.validate(a, ga));
        assert!(!slab.validate(a, g_after));

        // Double-free must be a no-op and never chain a slot twice.
        slab.free(a);
        assert_eq!(slab.generation(a), Some(g_after));
        let b = slab.alloc().expect("reused slot");
        assert_eq!(a, b);
        let c = slab.alloc().expect("second slot");
        assert_ne!(b, c);
        assert!(!slab.validate(INVALID_IDX, 0));
    }

    #[test]
    fn slab_exhausts_and_recovers() {
        let mut slab: SessionSlab<32> = SessionSlab::new();
        let mut held = Vec::new();
        while let Some(i) = slab.alloc() {
            assert!(!held.contains(&i));
            held.push(i);
        }
        assert_eq!(held.len(), 32);
        assert!(slab.alloc().is_none());
        let one = held.pop().expect("held slot");
        slab.free(one);
        assert_eq!(slab.alloc(), Some(one));
    }
}
