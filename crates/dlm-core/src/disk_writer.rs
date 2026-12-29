//! Dedicated OS thread positional disk writer + non-blocking crash-safe flusher thread.
//!
//! Keeps blocking file I/O and `sync_data()` completely off Tokio worker threads,
//! holds RAII `BudgetLease` until bytes are written, and reports flushed offsets
//! strictly AFTER `sync_data()` completes.
//!
//! - Contiguous out-of-order coalescing via `SegFlushState` keeps `flushed`
//!   strictly gap-free across race handoffs and partial overlaps.
//! - Periodic `sync_data()` runs on a cloned handle in a dedicated flusher thread
//!   so slow HDDs/USB/SMB flushes never freeze `write_at` / `seek_write`.
//! - `unacked_writes` are ONLY reset once `sync_tx.try_send()` succeeds (never
//!   lost when a previous flush is still running).
//! - Windows: `FSCTL_SET_SPARSE` (with non-NULL `lpBytesReturned`) before `set_len`,
//!   atomic `MoveFileExW` with retry, and credential-stripped `Zone.Identifier` ADS.

use crate::alloc_budget::BudgetLease;
use crate::buffer_pool::PooledBuf;
use crate::error::CoreError;
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use std::sync::mpsc as std_mpsc;
use tokio::sync::{mpsc, oneshot};

pub type FlushTuple = (u32, u64, u32);
pub type FlushReplyRx = oneshot::Receiver<io::Result<Vec<FlushTuple>>>;

#[derive(Debug)]
pub enum WriterMsg {
    Write {
        seg_index: u32,
        seg_start: u64,
        offset: u64,
        data: PooledBuf,
        _lease: BudgetLease,
    },
    /// Non-blocking: snapshots written contiguous offsets and dispatches
    /// `sync_data()` to the dedicated flusher thread (skips cleanly if a
    /// previous slow flush is still in progress).
    FlushAndReport {
        reply: oneshot::Sender<io::Result<Vec<FlushTuple>>>,
    },
}

struct FlushReq {
    snapshot: Vec<FlushTuple>,
    reply: oneshot::Sender<io::Result<Vec<FlushTuple>>>,
}

/// Gap-free flush tracking for one segment: out-of-order writes are buffered
/// in `pending` and only advance `contig_flushed` once preceding gaps fill.
#[derive(Debug)]
struct SegFlushState {
    contig_flushed: u64,
    /// Pending `[offset -> end]` ranges strictly ahead of `contig_flushed`.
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
        if off <= self.contig_flushed {
            if end > self.contig_flushed {
                self.contig_flushed = end;
            }
            // Drain any pending ranges that touch or overlap the new high-water mark.
            while let Some((&k, &v)) = self.pending.first_key_value() {
                if k <= self.contig_flushed {
                    self.pending.remove(&k);
                    if v > self.contig_flushed {
                        self.contig_flushed = v;
                    }
                } else {
                    break;
                }
            }
        } else {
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
    writer_join: std::thread::JoinHandle<io::Result<Vec<FlushTuple>>>,
    flusher_join: std::thread::JoinHandle<io::Result<()>>,
}

impl DiskWriterHandle {
    /// Enqueues a non-blocking periodic flush and returns its reply channel
    /// immediately so `task.rs` can poll it inside `tokio::select!` without
    /// stalling progress ticks or worker joins during slow `sync_data()` calls.
    pub async fn start_flush(&self) -> Result<FlushReplyRx, CoreError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WriterMsg::FlushAndReport { reply: reply_tx })
            .await
            .map_err(|_| CoreError::Internal("disk writer channel closed".to_owned()))?;
        Ok(reply_rx)
    }

    /// Drains all enqueued writes, joins the writer thread, executes the final
    /// blocking `sync_data()` barrier on the flusher thread, and returns all
    /// remaining unacked offsets.
    pub async fn finish(self) -> Result<Vec<FlushTuple>, CoreError> {
        drop(self.tx);
        let writer_join = self.writer_join;
        let flusher_join = self.flusher_join;
        tokio::task::spawn_blocking(move || {
            let final_res = writer_join
                .join()
                .map_err(|_| CoreError::Internal("disk writer thread panicked".to_owned()))?;
            let flush_res = flusher_join
                .join()
                .map_err(|_| CoreError::Internal("disk flusher thread panicked".to_owned()))?;
            // Preserve writer root-cause errors (e.g. ENOSPC) first, then require
            // final `sync_data()` success before claiming offsets are durable.
            let final_tuples = final_res.map_err(CoreError::DiskIo)?;
            flush_res.map_err(CoreError::DiskIo)?;
            Ok(final_tuples)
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

    // Windows parity: mark `.dlmpart` sparse BEFORE extending length so
    // `set_len` does not commit real clusters on NTFS. Best-effort only
    // (FAT32/exFAT do not support sparse files).
    #[cfg(windows)]
    let _ = make_sparse(&file);

    if let Some(len) = prealloc_len {
        let current = file.metadata()?.len();
        if current != len {
            file.set_len(len)?;
        }
    }

    let sync_file = file.try_clone()?;
    let (tx, mut rx) = mpsc::channel::<WriterMsg>(channel_capacity.max(8));
    let (sync_tx, sync_rx) = std_mpsc::sync_channel::<FlushReq>(1);

    let flusher_join = std::thread::Builder::new()
        .name("seaway-disk-flusher".to_owned())
        .spawn(move || flusher_loop(&sync_file, &sync_rx))
        .map_err(CoreError::DiskIo)?;

    let writer_join = std::thread::Builder::new()
        .name("seaway-disk-writer".to_owned())
        .spawn(move || writer_loop(&file, &mut rx, sync_tx, initial_flushed))
        .map_err(CoreError::DiskIo)?;

    Ok(DiskWriterHandle {
        tx,
        writer_join,
        flusher_join,
    })
}

fn writer_loop(
    file: &File,
    rx: &mut mpsc::Receiver<WriterMsg>,
    sync_tx: std_mpsc::SyncSender<FlushReq>,
    initial_flushed: Vec<(u32, u64)>,
) -> io::Result<Vec<FlushTuple>> {
    let mut states: HashMap<u32, SegFlushState> = initial_flushed
        .into_iter()
        .map(|(idx, flushed)| (idx, SegFlushState::new(flushed)))
        .collect();

    while let Some(msg) = rx.blocking_recv() {
        match msg {
            WriterMsg::Write {
                seg_index,
                seg_start,
                offset,
                data,
                _lease,
            } => {
                write_all_at(file, offset, data.as_slice())?;
                let end = offset.saturating_add(data.len() as u64);
                states
                    .entry(seg_index)
                    .or_insert_with(|| SegFlushState::new(seg_start))
                    .record(offset, end);
                // `_lease` drops here, returning RAM budget permit to workers.
            }
            WriterMsg::FlushAndReport { reply } => {
                // Non-destructive snapshot: NEVER clear `unacked_writes` unless
                // `sync_tx.try_send()` actually accepts the request.
                let snapshot: Vec<FlushTuple> = states
                    .iter()
                    .filter(|(_, s)| s.unacked_writes > 0)
                    .map(|(&idx, s)| (idx, s.contig_flushed, s.unacked_writes))
                    .collect();
                if snapshot.is_empty() {
                    let _ = reply.send(Ok(Vec::new()));
                    continue;
                }
                match sync_tx.try_send(FlushReq {
                    snapshot: snapshot.clone(),
                    reply,
                }) {
                    Ok(()) => {
                        for (idx, _, acked) in snapshot {
                            if let Some(st) = states.get_mut(&idx) {
                                st.unacked_writes = st.unacked_writes.saturating_sub(acked);
                            }
                        }
                    }
                    Err(std_mpsc::TrySendError::Full(req)) => {
                        // Previous `sync_data()` still running; retain `unacked_writes`.
                        let _ = req.reply.send(Ok(Vec::new()));
                    }
                    Err(std_mpsc::TrySendError::Disconnected(req)) => {
                        let _ = req.reply.send(Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "disk flusher thread exited",
                        )));
                    }
                }
            }
        }
    }

    // Dropping `sync_tx` signals the flusher thread to run its final `sync_data()`.
    drop(sync_tx);

    Ok(states
        .into_iter()
        .map(|(idx, s)| (idx, s.contig_flushed, s.unacked_writes))
        .collect())
}

fn flusher_loop(sync_file: &File, sync_rx: &std_mpsc::Receiver<FlushReq>) -> io::Result<()> {
    let mut persistent_err: Option<String> = None;

    while let Ok(req) = sync_rx.recv() {
        match sync_file.sync_data() {
            Ok(()) => {
                let _ = req.reply.send(Ok(req.snapshot));
            }
            Err(e) => {
                persistent_err = Some(e.to_string());
                let _ = req.reply.send(Err(e));
            }
        }
    }

    // Final crash-safety barrier before `finish()` returns.
    sync_file.sync_data()?;
    if let Some(msg) = persistent_err {
        return Err(io::Error::other(format!(
            "periodic sync_data failed: {msg}"
        )));
    }
    Ok(())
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
/// Windows-only; a failure is non-fatal for correctness.
#[cfg(windows)]
fn make_sparse(file: &File) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::System::IO::DeviceIoControl;
    use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;

    // MSDN contract: when `lpOverlapped` is NULL, `lpBytesReturned` MUST be non-NULL
    // even if the control code produces no output data.
    let mut bytes_returned: u32 = 0;
    #[allow(unsafe_code)]
    // SAFETY: `file` owns a valid handle, `bytes_returned` is valid writable storage,
    // and synchronous mode is used (`lpOverlapped` = NULL).
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle() as HANDLE,
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0u32,
            std::ptr::null_mut(),
            0u32,
            &raw mut bytes_returned,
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
/// On Windows this uses `MoveFileExW(REPLACE_EXISTING | WRITE_THROUGH)` with
/// bounded retries on sharing violations. Cross-device moves copy to a sibling
/// temporary file, call `sync_data()` on the writable handle (required by Win32
/// `FlushFileBuffers`), atomically replace `final_path`, and remove `part_path`.
pub fn finalize_file(part_path: &Path, final_path: &Path) -> io::Result<()> {
    match atomic_replace(part_path, final_path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::CrossesDevices => {
            cross_device_replace(part_path, final_path)
        }
        Err(e) => Err(e),
    }
}

fn cross_device_replace(part_path: &Path, final_path: &Path) -> io::Result<()> {
    let mut tmp_os = final_path.as_os_str().to_os_string();
    tmp_os.push(format!(".{}.dlmcopy", std::process::id()));
    let tmp_path = std::path::PathBuf::from(tmp_os);

    let copy_res = (|| -> io::Result<()> {
        let mut src = File::open(part_path)?;
        let mut dst = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        io::copy(&mut src, &mut dst)?;
        // Sync on the writable handle (`File::open` read-only fails FlushFileBuffers on Windows).
        dst.sync_data()?;
        drop(dst);
        atomic_replace(&tmp_path, final_path)
    })();

    if let Err(e) = copy_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }
    std::fs::remove_file(part_path)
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

/// Writes the Windows Mark-of-the-Web (`Zone.Identifier` alternate data stream)
/// so SmartScreen/Explorer treat downloaded files as Internet Zone (`ZoneId=3`).
/// Uses `OsString` (no lossy UTF-8 conversion) and strips URL userinfo
/// (`user:pass@`) so credentials are never persisted in the ADS.
#[cfg(windows)]
pub fn write_zone_identifier(
    final_path: &Path,
    host_url: Option<&str>,
    referrer_url: Option<&str>,
) {
    use std::fmt::Write as _;
    use std::io::Write as _;

    let mut content = String::from("[ZoneTransfer]\r\nZoneId=3\r\n");
    if let Some(r) = referrer_url.map(sanitize_ads_url).filter(|s| !s.is_empty()) {
        let _ = write!(content, "ReferrerUrl={r}\r\n");
    }
    if let Some(h) = host_url.map(sanitize_ads_url).filter(|s| !s.is_empty()) {
        let _ = write!(content, "HostUrl={h}\r\n");
    }

    let mut ads_os = final_path.as_os_str().to_os_string();
    ads_os.push(":Zone.Identifier:$DATA");
    let ads_path = std::path::PathBuf::from(ads_os);

    if let Ok(mut f) = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(ads_path)
    {
        let _ = f.write_all(content.as_bytes());
    }
    // Non-NTFS filesystems (FAT32/exFAT) return an error harmlessly; ignore.
}

#[cfg(windows)]
fn sanitize_ads_url(raw: &str) -> String {
    let cleaned = raw.replace(['\r', '\n', '\0'], "");
    if let Ok(mut parsed) = url::Url::parse(&cleaned)
        && (!parsed.username().is_empty() || parsed.password().is_some())
    {
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
        return parsed.into();
    }
    cleaned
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
    use crate::alloc_budget::BufferBudget;

    #[test]
    fn out_of_order_and_overlapping_chunks_coalesce_gap_free() {
        let mut st = SegFlushState::new(0);
        st.record(128, 256);
        st.record(192, 320); // overlaps pending [128, 256)
        assert_eq!(st.contig_flushed, 0);
        st.record(0, 128);
        // Must drain both [128, 256) AND overlapping [192, 320).
        assert_eq!(st.contig_flushed, 320);
        assert_eq!(st.unacked_writes, 3);
        // Partial overlap across the current high-water mark advances cleanly.
        st.record(300, 400);
        assert_eq!(st.contig_flushed, 400);
        assert_eq!(st.unacked_writes, 4);
        // Stale duplicate below high-water mark does not move cursor backward.
        st.record(0, 32);
        assert_eq!(st.contig_flushed, 400);
    }

    #[tokio::test]
    async fn flusher_full_never_leaks_unacked_writes() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let part = dir.path().join("t.dlmpart");
        let handle = spawn_disk_writer(&part, Some(1024), true, 16, vec![(0, 0)])?;
        let g = BufferBudget::new(1024 * 1024);
        let j = BufferBudget::new(1024 * 1024);

        let mut total_acked = 0u32;
        let mut last_contig = 0u64;
        for i in 0..8u64 {
            let Some(lease) = BufferBudget::acquire_pair(&g, &j, 128).await else {
                return Err("budget acquire failed".into());
            };
            handle
                .tx
                .send(WriterMsg::Write {
                    seg_index: 0,
                    seg_start: 0,
                    offset: i * 128,
                    data: PooledBuf::unpooled(vec![0xABu8; 128]),
                    _lease: lease,
                })
                .await?;
            let rx = handle.start_flush().await?;
            if let Ok(Ok(updates)) = rx.await {
                for (_, c, acks) in updates {
                    last_contig = last_contig.max(c);
                    total_acked = total_acked.saturating_add(acks);
                }
            }
        }

        let rem = handle.finish().await?;
        for (_, c, acks) in rem {
            last_contig = last_contig.max(c);
            total_acked = total_acked.saturating_add(acks);
        }
        assert_eq!(total_acked, 8);
        assert_eq!(last_contig, 1024);
        Ok(())
    }
}
