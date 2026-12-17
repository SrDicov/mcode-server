//! Append-only binary WAL writer (`pwritev` + `fdatasync` + fail-stop).

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

use mcode_core::MAX_HISTORY_BYTES;
#[cfg(test)]
use mcode_core::wal::WAL_FILE;
use mcode_core::wal::{HEADER_LEN, MAGIC, RecordKind, VERSION, WalRecordHeader};

use crate::error::{Error, Result};

pub const WAL_MIGRATING_TMP: &str = "events.wal.tmp";

/// One decoded WAL record.
#[derive(Clone, Debug)]
pub struct WalRecord {
    pub header: WalRecordHeader,
    pub payload: Vec<u8>,
}

/// Replay scan result up to the first torn or corrupt tail.
#[derive(Clone, Debug, Default)]
pub struct WalReplay {
    pub records: Vec<WalRecord>,
    pub valid_len: u64,
    pub truncated: bool,
}

/// Scans `path` and stops at the first incomplete header/payload, unknown version, or CRC mismatch.
pub fn replay_wal(path: &Path) -> Result<WalReplay> {
    let mut out = WalReplay::default();
    let Ok(mut f) = File::open(path) else {
        return Ok(out);
    };
    let mut offset = 0u64;
    loop {
        f.seek(SeekFrom::Start(offset))?;
        let mut head = [0u8; HEADER_LEN];
        match f.read_exact(&mut head) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                let mut probe = [0u8; 1];
                f.seek(SeekFrom::Start(offset))?;
                out.truncated = matches!(f.read(&mut probe), Ok(1));
                break;
            }
            Err(e) => return Err(e.into()),
        }
        let Some(header) = WalRecordHeader::decode(&head) else {
            out.truncated = true;
            break;
        };
        if header.magic == MAGIC && header.version != VERSION {
            return Err(Error::Mcd(
                mcode_core::mcd::ErrorCode::Unsupported,
                format!(
                    "wal {} uses unsupported version {} (expected {VERSION}); migration required",
                    path.display(),
                    header.version
                ),
            ));
        }
        if header.payload_len as u64 > MAX_HISTORY_BYTES {
            out.truncated = true;
            break;
        }
        let mut payload = vec![0u8; header.payload_len as usize];
        match f.read_exact(&mut payload) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                out.truncated = true;
                break;
            }
            Err(e) => return Err(e.into()),
        }
        if !header.valid(&payload) {
            out.truncated = true;
            break;
        }
        offset += HEADER_LEN as u64 + u64::from(header.payload_len);
        out.valid_len = offset;
        out.records.push(WalRecord { header, payload });
    }
    Ok(out)
}

fn fdatasync_file(f: &File) -> io::Result<()> {
    loop {
        // SAFETY: `f` is a valid open descriptor owned by the caller for this call.
        if unsafe { libc::fdatasync(f.as_raw_fd()) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

fn pwritev_all(f: &File, blob: &[u8], offset: u64) -> io::Result<()> {
    let mut written = 0usize;
    while written < blob.len() {
        let iov = libc::iovec {
            // SAFETY: `blob` stays alive across the syscall; `written < blob.len()`.
            iov_base: unsafe { blob.as_ptr().add(written) } as *mut libc::c_void,
            iov_len: blob.len() - written,
        };
        let off = libc::off_t::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "wal offset overflow"))?
            + written as libc::off_t;
        // SAFETY: `f` is open and writable; `iov` points inside `blob`.
        let n = unsafe { libc::pwritev(f.as_raw_fd(), &iov, 1, off) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "wal pwritev zero"));
        }
        written += n as usize;
    }
    Ok(())
}

/// Fail-stop group-commit WAL writer (`pwritev` + `fdatasync`).
pub struct WalWriter {
    file: File,
    path: PathBuf,
    next_lsn: u64,
    committed_len: u64,
    poisoned: bool,
    syncer: fn(&File) -> io::Result<()>,
}

impl WalWriter {
    /// Opens or creates `path`, truncating any torn tail after the last valid CRC32C record.
    pub fn open(path: &Path) -> Result<Self> {
        let replayed = replay_wal(path)?;
        let next_lsn = replayed.records.last().map_or(1, |r| r.header.lsn + 1);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        if replayed.truncated {
            file.set_len(replayed.valid_len)?;
        }
        Ok(Self {
            file,
            path: path.to_path_buf(),
            next_lsn,
            committed_len: replayed.valid_len,
            poisoned: false,
            syncer: fdatasync_file,
        })
    }

    #[cfg(test)]
    fn with_syncer(mut self, syncer: fn(&File) -> io::Result<()>) -> Self {
        self.syncer = syncer;
        self
    }

    /// Current durable byte length of the WAL file.
    #[must_use]
    pub const fn committed_len(&self) -> u64 {
        self.committed_len
    }

    /// Next LSN that will be assigned on append.
    #[must_use]
    pub const fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    /// Encodes, writes via `pwritev`, and `fdatasync`s a batch as one durable commit.
    pub fn append_batch(&mut self, items: &[(RecordKind, u64, &[u8])]) -> Result<Vec<u64>> {
        if self.poisoned {
            return Err(Error::Session(format!(
                "wal {} is poisoned after sync failure; reopen to recover",
                self.path.display()
            )));
        }
        let total_payloads: usize = items.iter().map(|(_, _, p)| HEADER_LEN + p.len()).sum();
        let mut blob = Vec::with_capacity(total_payloads);
        let mut lsns = Vec::with_capacity(items.len());
        for &(kind, session_id, payload) in items {
            if payload.len() as u64 > MAX_HISTORY_BYTES {
                return Err(Error::Cap {
                    what: "wal payload",
                    limit: MAX_HISTORY_BYTES as usize,
                });
            }
            let lsn = self.next_lsn + lsns.len() as u64;
            let header = WalRecordHeader::signed(kind, 0, lsn, session_id, payload);
            let mut head = [0u8; HEADER_LEN];
            header.encode_into(&mut head);
            blob.extend_from_slice(&head);
            blob.extend_from_slice(payload);
            lsns.push(lsn);
        }
        if blob.is_empty() {
            return Ok(lsns);
        }
        if let Err(e) = pwritev_all(&self.file, &blob, self.committed_len)
            .and_then(|()| (self.syncer)(&self.file))
        {
            let _ = self.file.set_len(self.committed_len);
            let _ = self.file.write_at(&[], self.committed_len);
            self.poisoned = true;
            return Err(Error::Session(format!(
                "wal {} commit failed ({e}); rolled back to last durable LSN",
                self.path.display()
            )));
        }
        self.committed_len += blob.len() as u64;
        if let Some(last) = lsns.last() {
            self.next_lsn = last + 1;
        }
        Ok(lsns)
    }

    /// Appends and syncs one WAL record.
    pub fn append(&mut self, kind: RecordKind, session_id: u64, payload: &[u8]) -> Result<u64> {
        Ok(self.append_batch(&[(kind, session_id, payload)])?[0])
    }

    /// Surfaces any prior poison state and re-syncs the descriptor.
    pub fn sync(&self) -> Result<()> {
        if self.poisoned {
            return Err(Error::Session(format!(
                "wal {} is poisoned after sync failure; reopen to recover",
                self.path.display()
            )));
        }
        (self.syncer)(&self.file)?;
        Ok(())
    }

    /// Closes the current file and reopens `path` after atomic compaction or `/clear`.
    pub fn restart(&mut self, path: &Path) -> Result<()> {
        *self = Self::open(path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tear_pbt::prelude::*;

    fn tmpdir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("mcode-wal-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn eio_sync(_f: &File) -> io::Result<()> {
        Err(io::Error::other("injected EIO"))
    }

    #[test]
    fn write_replay_crash_truncate_and_eio_fail_stop() {
        let dir = tmpdir("crash-eio");
        let path = dir.join(WAL_FILE);
        {
            let mut w = WalWriter::open(&path).unwrap();
            w.append_batch(&[
                (RecordKind::TurnStart, 9, b"start"),
                (RecordKind::Msg, 9, b"uno"),
                (RecordKind::ModelSet, 9, b"deepseek-flash|high"),
            ])
            .unwrap();
        }
        // Truncate inside the 3rd record and confirm recovery stops cleanly at LSN 2.
        let len = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 3)
            .unwrap();
        let r = replay_wal(&path).unwrap();
        assert!(r.truncated);
        assert_eq!(r.records.len(), 2);
        assert_eq!(r.records[1].header.lsn, 2);

        let mut w = WalWriter::open(&path).unwrap().with_syncer(eio_sync);
        assert_eq!(w.next_lsn(), 3);
        let err = w.append(RecordKind::Msg, 9, b"fail").unwrap_err();
        assert!(err.to_string().contains("rolled back"));
        assert!(w.append(RecordKind::Msg, 9, b"after").is_err());

        let r2 = replay_wal(&path).unwrap();
        assert!(!r2.truncated);
        assert_eq!(r2.records.len(), 2);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tear_pbt::test]
    fn tear_pbt_wal_reopen_recovers_after_partial_truncation(
        _cx: &mut PropCx,
        payloads: Vec<Vec<u8>>,
        cut_tail: u16,
    ) {
        let dir = tmpdir("pbt-reopen");
        let path = dir.join(WAL_FILE);
        let items: Vec<Vec<u8>> = payloads
            .into_iter()
            .take(12)
            .map(|mut p| {
                p.truncate(256);
                p
            })
            .collect();

        let total_len: u64 = {
            let mut w = WalWriter::open(&path).unwrap();
            let batch: Vec<(RecordKind, u64, &[u8])> = items
                .iter()
                .map(|p| (RecordKind::Msg, 7u64, p.as_slice()))
                .collect();
            w.append_batch(&batch).unwrap();
            w.committed_len()
        };

        if total_len > 0 {
            let cut = u64::from(cut_tail) % (total_len + 1);
            let new_len = total_len - cut;
            OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(new_len)
                .unwrap();

            let mut expected_count = 0usize;
            let mut offset = 0u64;
            for p in &items {
                let rec_len = HEADER_LEN as u64 + p.len() as u64;
                if offset + rec_len <= new_len {
                    expected_count += 1;
                    offset += rec_len;
                } else {
                    break;
                }
            }

            let replayed = replay_wal(&path).unwrap();
            prop_assert_eq!(replayed.records.len(), expected_count);
            prop_assert_eq!(replayed.valid_len, offset);

            // Reopening must truncate any partial tail and allow lossless subsequent appends.
            let mut w2 = WalWriter::open(&path).unwrap();
            prop_assert_eq!(w2.committed_len(), offset);
            let lsn = w2.append(RecordKind::Audit, 7, b"after_reopen").unwrap();
            prop_assert_eq!(lsn, expected_count as u64 + 1);
        }
        std::fs::remove_dir_all(&dir).ok();
    }
}
