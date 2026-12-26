//! Dedicated OS thread positional disk writer.
//! Keeps blocking file I/O and `sync_data()` completely off Tokio worker threads,
//! holds RAII `BudgetLease` until bytes are written, and reports flushed offsets
//! strictly AFTER `sync_data()` completes.
//!
//! Wave 1: contiguous out-of-order coalescing via `SegFlushState` — even when two
//! adjacent non-overlapping chunks land 1 ms out of order (race handoff), the
//! reported `flushed` offset stays strictly gap-free.

use crate::alloc_budget::BudgetLease;
use crate::error::CoreError;
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub enum WriterMsg {
    Write {
        seg_index: u32,
        seg_start: u64,
        offset: u64,
        data: Bytes,
        _lease: BudgetLease,
    },
    /// Calls `file.sync_data()` and replies with confirmed contiguous
    /// `(seg_index, contig_flushed, acked_writes)` per segment written so far.
    FlushAndReport {
        reply: oneshot::Sender<io::Result<Vec<(u32, u64, u32)>>>,
    },
}

/// Gap-free flush tracking for one segment: out-of-order writes are buffered
/// in `pending` and only advance `contig_flushed` when the gap fills.
#[derive(Debug)]
struct SegFlushState {
    contig_flushed: u64,
    /// Non-contiguous `[offset -> end]` ranges waiting for a preceding gap.
    pending: BTreeMap<u64, u64>,
    unacked_writes: u32,
}

impl SegFlushState {
    fn new(flushed_start: u64) -> Self {
        Self {
            contig_flushed: flushed_start,
            pending: BTreeMap::new(),
            unacked_writes: 0,
        }
    }

    fn record(&mut self, off: u64, end: u64) {
        self.unacked_writes = self.unacked_writes.saturating_add(1);
        if off == self.contig_flushed {
            if end > self.contig_flushed {
                self.contig_flushed = end;
            }
            while let Some(next_end) = self.pending.remove(&self.contig_flushed) {
                if next_end > self.contig_flushed {
                    self.contig_flushed = next_end;
                }
            }
        } else if off > self.contig_flushed {
            self.pending
                .entry(off)
                .and_modify(|e| {
                    if end > *e {
                        *e = end;
                    }
                })
                .or_insert(end);
        }
    }
}

#[derive(Debug)]
pub struct DiskWriterHandle {
    pub tx: mpsc::Sender<WriterMsg>,
    join: std::thread::JoinHandle<io::Result<Vec<(u32, u64, u32)>>>,
}

impl DiskWriterHandle {
    pub async fn flush_and_report(&self) -> Result<Vec<(u32, u64, u32)>, CoreError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WriterMsg::FlushAndReport { reply: reply_tx })
            .await
            .map_err(|_| CoreError::Internal("disk writer channel closed".to_owned()))?;
        let res = reply_rx
            .await
            .map_err(|_| CoreError::Internal("disk writer dropped flush reply".to_owned()))?;
        res.map_err(CoreError::DiskIo)
    }

    /// Drops sender so writer drains all enqueued chunks, calls `sync_data()`, and exits.
    pub async fn finish(self) -> Result<Vec<(u32, u64, u32)>, CoreError> {
        drop(self.tx);
        let join = self.join;
        tokio::task::spawn_blocking(move || {
            join.join()
                .map_err(|_| CoreError::Internal("disk writer thread panicked".to_owned()))?
                .map_err(CoreError::DiskIo)
        })
        .await
        .map_err(|e| CoreError::Internal(format!("spawn_blocking failed: {e}")))?
    }
}

pub fn spawn_disk_writer(
    part_path: &Path,
    prealloc_len: Option<u64>,
    truncate_fresh: bool,
    channel_capacity: usize,
    initial_flushed: Vec<(u32, u64)>,
) -> Result<DiskWriterHandle, CoreError> {
    if let Some(parent) = part_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(truncate_fresh)
        .open(part_path)?;

    // Windows parity: mark the `.dlmpart` sparse BEFORE extending its length,
    // so `set_len` preallocation does not commit real clusters on NTFS.
    // Best-effort: FAT/exFAT volumes do not support sparse files.
    #[cfg(windows)]
    let _ = make_sparse(&file);

    if let Some(len) = prealloc_len {
        let current = file.metadata()?.len();
        if current != len {
            file.set_len(len)?;
        }
    }

    let (tx, mut rx) = mpsc::channel::<WriterMsg>(channel_capacity.max(8));

    let join = std::thread::Builder::new()
        .name("dlm-disk-writer".to_owned())
        .spawn(move || writer_loop(&file, &mut rx, initial_flushed))
        .map_err(CoreError::DiskIo)?;

    Ok(DiskWriterHandle { tx, join })
}

fn writer_loop(
    file: &File,
    rx: &mut mpsc::Receiver<WriterMsg>,
    initial_flushed: Vec<(u32, u64)>,
) -> io::Result<Vec<(u32, u64, u32)>> {
    let mut states: HashMap<u32, SegFlushState> = initial_flushed
        .into_iter()
        .map(|(idx, flushed)| (idx, SegFlushState::new(flushed)))
        .collect();
    let mut dirty = false;

    while let Some(msg) = rx.blocking_recv() {
        match msg {
            WriterMsg::Write {
                seg_index,
                seg_start,
                offset,
                data,
                _lease,
            } => {
                write_all_at(file, offset, &data)?;
                let end = offset.saturating_add(data.len() as u64);
                let state = states
                    .entry(seg_index)
                    .or_insert_with(|| SegFlushState::new(seg_start));
                state.record(offset, end);
                dirty = true;
                // `_lease` drops here, returning RAM budget permit to workers.
            }
            WriterMsg::FlushAndReport { reply } => {
                let res = if dirty {
                    file.sync_data().map(|()| {
                        dirty = false;
                        drain_report(&mut states)
                    })
                } else {
                    Ok(drain_report(&mut states))
                };
                let _ = reply.send(res);
            }
        }
    }

    // Final crash-safe barrier before thread exits.
    if dirty {
        file.sync_data()?;
    }
    Ok(drain_report(&mut states))
}

/// Reports each segment's confirmed contiguous offset and resets its
/// unacked-write counter (every write since the last reply is now acked).
fn drain_report(states: &mut HashMap<u32, SegFlushState>) -> Vec<(u32, u64, u32)> {
    states
        .iter_mut()
        .map(|(&idx, st)| {
            let acked = st.unacked_writes;
            st.unacked_writes = 0;
            (idx, st.contig_flushed, acked)
        })
        .collect()
}

#[cfg(unix)]
fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let written = file.write_at(buf, offset)?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "write_at returned 0 bytes",
            ));
        }
        buf = &buf[written..];
        offset = offset.saturating_add(written as u64);
    }
    Ok(())
}

#[cfg(windows)]
fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let written = file.seek_write(buf, offset)?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "seek_write returned 0 bytes",
            ));
        }
        buf = &buf[written..];
        offset = offset.saturating_add(written as u64);
    }
    Ok(())
}

/// Marks an NTFS file as sparse via `FSCTL_SET_SPARSE` so `set_len`
/// preallocation stays logical instead of committing real disk clusters.
/// Windows-only; a failure is non-fatal for correctness (callers may ignore).
#[cfg(windows)]
fn make_sparse(file: &File) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::System::IO::DeviceIoControl;
    // windows-sys 0.61 moved FSCTL_* into Win32::System::Ioctl.
    use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;

    #[allow(unsafe_code)]
    // SAFETY: `file` owns a valid handle; FSCTL_SET_SPARSE takes no input or
    // output buffers and we do not use an OVERLAPPED (synchronous completion).
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle() as HANDLE,
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0u32,
            std::ptr::null_mut(),
            0u32,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Atomically moves `.dlmpart` into its final destination path.
///
/// On Windows this uses `MoveFileExW(REPLACE_EXISTING | WRITE_THROUGH)` with a
/// bounded retry on sharing violations (antivirus/search-indexer handles),
/// replacing the old destructive `remove_file`-before-`rename` sequence that
/// could lose the final file if the process died in between. Cross-device
/// moves still fall back to copy + `sync_data` + remove.
pub fn finalize_file(part_path: &Path, final_path: &Path) -> io::Result<()> {
    match atomic_replace(part_path, final_path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::CrossesDevices => {
            std::fs::copy(part_path, final_path)?;
            let copied = File::open(final_path)?;
            copied.sync_data()?;
            std::fs::remove_file(part_path)
        }
        Err(e) => Err(e),
    }
}

/// Atomic same-filesystem replace of `final_path` with `part_path`.
fn atomic_replace(part_path: &Path, final_path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
        };

        const ERROR_ACCESS_DENIED: i32 = 5;
        const ERROR_SHARING_VIOLATION: i32 = 32;
        const ERROR_NOT_SAME_DEVICE: i32 = 17;

        let mut src: Vec<u16> = part_path.as_os_str().encode_wide().collect();
        src.push(0);
        let mut dst: Vec<u16> = final_path.as_os_str().encode_wide().collect();
        dst.push(0);

        let flags = MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH;
        for attempt in 0..5u32 {
            #[allow(unsafe_code)]
            // SAFETY: `src` and `dst` are valid NUL-terminated UTF-16 buffers
            // that outlive the call.
            let ok = unsafe { MoveFileExW(src.as_ptr(), dst.as_ptr(), flags) };
            if ok != 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_NOT_SAME_DEVICE) {
                // Let the caller's copy+sync+remove fallback take over.
                return Err(io::Error::from(io::ErrorKind::CrossesDevices));
            }
            if matches!(
                err.raw_os_error(),
                Some(ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION)
            ) && attempt < 4
            {
                std::thread::sleep(std::time::Duration::from_millis(
                    50 * u64::from(attempt + 1),
                ));
                continue;
            }
            return Err(err);
        }
        Err(io::Error::other("MoveFileExW exhausted retries"))
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(part_path, final_path)
    }
}

/// Writes the Windows Mark-of-the-Web (`Zone.Identifier` alternate data
/// stream) so SmartScreen/Explorer treat downloaded executables and documents
/// as untrusted Internet Zone (ZoneId=3). Always writes ZoneId=3 even when the
/// source URLs are omitted (privacy mode); non-NTFS filesystems fail silently.
#[cfg(windows)]
pub fn write_zone_identifier(
    final_path: &Path,
    host_url: Option<&str>,
    referrer_url: Option<&str>,
) {
    use std::fmt::Write as _;
    use std::io::Write as _;
    let sanitize = |s: &str| s.replace(['\r', '\n', '\0'], "");
    let mut content = String::from("[ZoneTransfer]\r\nZoneId=3\r\n");
    if let Some(r) = referrer_url.map(sanitize).filter(|s| !s.is_empty()) {
        let _ = write!(content, "ReferrerUrl={r}\r\n");
    }
    if let Some(h) = host_url.map(sanitize).filter(|s| !s.is_empty()) {
        let _ = write!(content, "HostUrl={h}\r\n");
    }
    let ads_path = format!("{}:Zone.Identifier:$DATA", final_path.display());
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(ads_path)
    {
        let _ = f.write_all(content.as_bytes());
    }
    // Non-NTFS filesystems (FAT32/exFAT) return an error harmlessly; ignore.
}

/// No-op on non-Windows platforms.
#[cfg(not(windows))]
pub fn write_zone_identifier(
    _final_path: &Path,
    _host_url: Option<&str>,
    _referrer_url: Option<&str>,
) {
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn out_of_order_chunks_coalesce_gap_free() {
        let mut st = SegFlushState::new(0);
        // Chunk C lands before B: stays pending.
        st.record(128, 192);
        assert_eq!(st.contig_flushed, 0);
        // Chunk A fills the gap and coalesces C.
        st.record(0, 64);
        assert_eq!(st.contig_flushed, 64);
        st.record(64, 128);
        assert_eq!(st.contig_flushed, 192);
        assert_eq!(st.unacked_writes, 3);
        // Duplicate/late chunk below the high-water mark neither moves the
        // cursor nor records a bogus pending range.
        st.record(0, 32);
        assert_eq!(st.contig_flushed, 192);
    }
}
