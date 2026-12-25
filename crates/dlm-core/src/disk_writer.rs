//! Dedicated OS thread positional disk writer.
//! Keeps blocking file I/O and `sync_data()` completely off Tokio worker threads,
//! holds RAII `BudgetLease` until bytes are written, and reports flushed offsets
//! strictly AFTER `sync_data()` completes.

use crate::alloc_budget::BudgetLease;
use crate::error::CoreError;
use bytes::Bytes;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub enum WriterMsg {
    Write {
        seg_index: u32,
        offset: u64,
        data: Bytes,
        _lease: BudgetLease,
    },
    /// Calls `file.sync_data()` and replies with confirmed contiguous high-water
    /// end offset per segment index written so far.
    FlushAndReport {
        reply: oneshot::Sender<io::Result<Vec<(u32, u64)>>>,
    },
}

#[derive(Debug)]
pub struct DiskWriterHandle {
    pub tx: mpsc::Sender<WriterMsg>,
    join: std::thread::JoinHandle<io::Result<Vec<(u32, u64)>>>,
}

impl DiskWriterHandle {
    pub async fn flush_and_report(&self) -> Result<Vec<(u32, u64)>, CoreError> {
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
    pub async fn finish(self) -> Result<Vec<(u32, u64)>, CoreError> {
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
        .spawn(move || writer_loop(&file, &mut rx))
        .map_err(CoreError::DiskIo)?;

    Ok(DiskWriterHandle { tx, join })
}

fn writer_loop(file: &File, rx: &mut mpsc::Receiver<WriterMsg>) -> io::Result<Vec<(u32, u64)>> {
    let mut high_water: BTreeMap<u32, u64> = BTreeMap::new();
    let mut dirty = false;

    while let Some(msg) = rx.blocking_recv() {
        match msg {
            WriterMsg::Write {
                seg_index,
                offset,
                data,
                _lease,
            } => {
                write_all_at(file, offset, &data)?;
                let end = offset.saturating_add(data.len() as u64);
                let entry = high_water.entry(seg_index).or_insert(end);
                if end > *entry {
                    *entry = end;
                }
                dirty = true;
                // `_lease` drops here, returning RAM budget permit to workers.
            }
            WriterMsg::FlushAndReport { reply } => {
                let res = if dirty {
                    file.sync_data().map(|()| {
                        dirty = false;
                        high_water.iter().map(|(&k, &v)| (k, v)).collect()
                    })
                } else {
                    Ok(high_water.iter().map(|(&k, &v)| (k, v)).collect())
                };
                let _ = reply.send(res);
            }
        }
    }

    // Final crash-safe barrier before thread exits.
    if dirty {
        file.sync_data()?;
    }
    Ok(high_water.into_iter().collect())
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
    use windows_sys::Win32::Storage::FileSystem::FSCTL_SET_SPARSE;
    use windows_sys::Win32::System::IO::DeviceIoControl;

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
pub fn finalize_file(part_path: &Path, final_path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        if final_path.exists() {
            std::fs::remove_file(final_path)?;
        }
    }
    match std::fs::rename(part_path, final_path) {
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
