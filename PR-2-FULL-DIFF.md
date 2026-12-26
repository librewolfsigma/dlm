diff --git a/crates/dlm-bench/src/main.rs b/crates/dlm-bench/src/main.rs
index f823e76..ac69748 100644
--- a/crates/dlm-bench/src/main.rs
+++ b/crates/dlm-bench/src/main.rs
@@ -136,6 +136,7 @@ async fn main() -> Result<(), Box<dyn std::error::Error>> {
         let cfg = EngineConfig {
             max_retries_per_segment: 64,
             min_split_bytes: 256 * 1024,
+            single_job_mode: true,
             ..EngineConfig::default()
         };
         let client = HttpClient::new(&cfg)?;
@@ -155,6 +156,7 @@ async fn main() -> Result<(), Box<dyn std::error::Error>> {
             force_http1: true,
             mirrors: Vec::new(),
             resume: None,
+            initial_probe: None,
         };
         let (_tx, rx) = watch::channel(false);
         let t0 = Instant::now();
diff --git a/crates/dlm-cli/src/main.rs b/crates/dlm-cli/src/main.rs
index eff5ab3..7829bf4 100644
--- a/crates/dlm-cli/src/main.rs
+++ b/crates/dlm-cli/src/main.rs
@@ -270,7 +270,10 @@ async fn cmd_get(
     mirrors: Vec<String>,
     quiet: bool,
 ) -> Result<(), String> {
-    let cfg = EngineConfig::default();
+    let cfg = EngineConfig {
+        single_job_mode: true,
+        ..EngineConfig::default()
+    };
     let client = HttpClient::new(&cfg).map_err(|e| e.to_string())?;
     let probe = probe_url(
         &client,
@@ -291,11 +294,11 @@ async fn cmd_get(
     let final_path = out.unwrap_or_else(|| PathBuf::from(&probe.suggested_filename));
     let part_path = PathBuf::from(format!("{}.dlmpart", final_path.display()));
     let spec = JobSpec {
-        url: probe.final_url,
+        url: url.clone(),
         referer,
         user_agent,
         headers: Vec::new(),
-        filename_hint: Some(probe.suggested_filename),
+        filename_hint: Some(probe.suggested_filename.clone()),
         final_path: final_path.clone(),
         part_path,
         max_connections: conns.clamp(1, 32),
@@ -309,6 +312,9 @@ async fn cmd_get(
         resume: None,
         // Multi-socket HTTP/1.1 by default; `--http2` opts into multiplexing.
         force_http1: !http2,
+        // The probe above already happened: hand it over so `run_job` never
+        // re-issues the duplicate `0-0` pre-probe request.
+        initial_probe: Some(probe),
     };
 
     let (cancel_tx, cancel_rx) = watch::channel(false);
diff --git a/crates/dlm-core/src/config.rs b/crates/dlm-core/src/config.rs
index 742e5a9..531e7b9 100644
--- a/crates/dlm-core/src/config.rs
+++ b/crates/dlm-core/src/config.rs
@@ -1,5 +1,6 @@
 //! Engine and per-job runtime configuration.
 
+use crate::probe::ProbeOutcome;
 use dlm_proto::{ChecksumAlgo, HeaderEntry, SegmentSnapshot};
 use std::path::PathBuf;
 use std::time::Duration;
@@ -25,6 +26,9 @@ pub struct EngineConfig {
     pub force_http1_for_segments: bool,
     /// Configurable HTTP/HTTPS/SOCKS5(h) proxy applied to both clients (Wave 1).
     pub proxy: dlm_proto::settings::ProxySettings,
+    /// When `true` (standalone CLI/bench), one job may scale up to the full global budget.
+    /// When `false` (daemon), per-job scaling is capped at half the global budget for fairness.
+    pub single_job_mode: bool,
 }
 
 impl Default for EngineConfig {
@@ -36,7 +40,7 @@ impl Default for EngineConfig {
             max_retries_per_segment: 8,
             min_split_bytes: 512 * 1024,
             segment_align_bytes: 4096,
-            worker_chunk_cap_bytes: 256 * 1024,
+            worker_chunk_cap_bytes: 512 * 1024, // was 256 * 1024 (B2)
             writer_channel_capacity: 64,
             checkpoint_interval: Duration::from_secs(2),
             progress_interval: Duration::from_millis(200),
@@ -45,6 +49,7 @@ impl Default for EngineConfig {
             default_user_agent: "Mozilla/5.0 (compatible; DLM/0.1)".to_owned(),
             force_http1_for_segments: true,
             proxy: dlm_proto::settings::ProxySettings::default(),
+            single_job_mode: false,
         }
     }
 }
@@ -78,4 +83,6 @@ pub struct JobSpec {
     pub force_http1: bool,
     /// Alternative mirror URLs for health-scored failover (Wave 2).
     pub mirrors: Vec<String>,
+    /// Optional probe already performed by caller (eliminates duplicate `0-0` RTT).
+    pub initial_probe: Option<ProbeOutcome>,
 }
diff --git a/crates/dlm-core/src/disk_writer.rs b/crates/dlm-core/src/disk_writer.rs
index 29db71e..39e8243 100644
--- a/crates/dlm-core/src/disk_writer.rs
+++ b/crates/dlm-core/src/disk_writer.rs
@@ -1,11 +1,17 @@
-//! Dedicated OS thread positional disk writer.
+//! Dedicated OS thread positional disk writer + non-blocking crash-safe flusher thread.
+//!
 //! Keeps blocking file I/O and `sync_data()` completely off Tokio worker threads,
 //! holds RAII `BudgetLease` until bytes are written, and reports flushed offsets
 //! strictly AFTER `sync_data()` completes.
 //!
-//! Wave 1: contiguous out-of-order coalescing via `SegFlushState` — even when two
-//! adjacent non-overlapping chunks land 1 ms out of order (race handoff), the
-//! reported `flushed` offset stays strictly gap-free.
+//! - Contiguous out-of-order coalescing via `SegFlushState` keeps `flushed`
+//!   strictly gap-free across race handoffs and partial overlaps.
+//! - Periodic `sync_data()` runs on a cloned handle in a dedicated flusher thread
+//!   so slow HDDs/USB/SMB flushes never freeze `write_at` / `seek_write`.
+//! - `unacked_writes` are ONLY reset once `sync_tx.try_send()` succeeds (never
+//!   lost when a previous flush is still running).
+//! - Windows: `FSCTL_SET_SPARSE` (with non-NULL `lpBytesReturned`) before `set_len`,
+//!   atomic `MoveFileExW` with retry, and credential-stripped `Zone.Identifier` ADS.
 
 use crate::alloc_budget::BudgetLease;
 use crate::error::CoreError;
@@ -14,8 +20,12 @@ use std::collections::{BTreeMap, HashMap};
 use std::fs::{File, OpenOptions};
 use std::io;
 use std::path::Path;
+use std::sync::mpsc as std_mpsc;
 use tokio::sync::{mpsc, oneshot};
 
+pub type FlushTuple = (u32, u64, u32);
+pub type FlushReplyRx = oneshot::Receiver<io::Result<Vec<FlushTuple>>>;
+
 #[derive(Debug)]
 pub enum WriterMsg {
     Write {
@@ -25,19 +35,25 @@ pub enum WriterMsg {
         data: Bytes,
         _lease: BudgetLease,
     },
-    /// Calls `file.sync_data()` and replies with confirmed contiguous
-    /// `(seg_index, contig_flushed, acked_writes)` per segment written so far.
+    /// Non-blocking: snapshots written contiguous offsets and dispatches
+    /// `sync_data()` to the dedicated flusher thread (skips cleanly if a
+    /// previous slow flush is still in progress).
     FlushAndReport {
-        reply: oneshot::Sender<io::Result<Vec<(u32, u64, u32)>>>,
+        reply: oneshot::Sender<io::Result<Vec<FlushTuple>>>,
     },
 }
 
+struct FlushReq {
+    snapshot: Vec<FlushTuple>,
+    reply: oneshot::Sender<io::Result<Vec<FlushTuple>>>,
+}
+
 /// Gap-free flush tracking for one segment: out-of-order writes are buffered
-/// in `pending` and only advance `contig_flushed` when the gap fills.
+/// in `pending` and only advance `contig_flushed` once preceding gaps fill.
 #[derive(Debug)]
 struct SegFlushState {
     contig_flushed: u64,
-    /// Non-contiguous `[offset -> end]` ranges waiting for a preceding gap.
+    /// Pending `[offset -> end]` ranges strictly ahead of `contig_flushed`.
     pending: BTreeMap<u64, u64>,
     unacked_writes: u32,
 }
@@ -53,16 +69,22 @@ impl SegFlushState {
 
     fn record(&mut self, off: u64, end: u64) {
         self.unacked_writes = self.unacked_writes.saturating_add(1);
-        if off == self.contig_flushed {
+        if off <= self.contig_flushed {
             if end > self.contig_flushed {
                 self.contig_flushed = end;
             }
-            while let Some(next_end) = self.pending.remove(&self.contig_flushed) {
-                if next_end > self.contig_flushed {
-                    self.contig_flushed = next_end;
+            // Drain any pending ranges that touch or overlap the new high-water mark.
+            while let Some((&k, &v)) = self.pending.first_key_value() {
+                if k <= self.contig_flushed {
+                    self.pending.remove(&k);
+                    if v > self.contig_flushed {
+                        self.contig_flushed = v;
+                    }
+                } else {
+                    break;
                 }
             }
-        } else if off > self.contig_flushed {
+        } else {
             self.pending
                 .entry(off)
                 .and_modify(|e| {
@@ -78,30 +100,42 @@ impl SegFlushState {
 #[derive(Debug)]
 pub struct DiskWriterHandle {
     pub tx: mpsc::Sender<WriterMsg>,
-    join: std::thread::JoinHandle<io::Result<Vec<(u32, u64, u32)>>>,
+    writer_join: std::thread::JoinHandle<io::Result<Vec<FlushTuple>>>,
+    flusher_join: std::thread::JoinHandle<io::Result<()>>,
 }
 
 impl DiskWriterHandle {
-    pub async fn flush_and_report(&self) -> Result<Vec<(u32, u64, u32)>, CoreError> {
+    /// Enqueues a non-blocking periodic flush and returns its reply channel
+    /// immediately so `task.rs` can poll it inside `tokio::select!` without
+    /// stalling progress ticks or worker joins during slow `sync_data()` calls.
+    pub async fn start_flush(&self) -> Result<FlushReplyRx, CoreError> {
         let (reply_tx, reply_rx) = oneshot::channel();
         self.tx
             .send(WriterMsg::FlushAndReport { reply: reply_tx })
             .await
             .map_err(|_| CoreError::Internal("disk writer channel closed".to_owned()))?;
-        let res = reply_rx
-            .await
-            .map_err(|_| CoreError::Internal("disk writer dropped flush reply".to_owned()))?;
-        res.map_err(CoreError::DiskIo)
+        Ok(reply_rx)
     }
 
-    /// Drops sender so writer drains all enqueued chunks, calls `sync_data()`, and exits.
-    pub async fn finish(self) -> Result<Vec<(u32, u64, u32)>, CoreError> {
+    /// Drains all enqueued writes, joins the writer thread, executes the final
+    /// blocking `sync_data()` barrier on the flusher thread, and returns all
+    /// remaining unacked offsets.
+    pub async fn finish(self) -> Result<Vec<FlushTuple>, CoreError> {
         drop(self.tx);
-        let join = self.join;
+        let writer_join = self.writer_join;
+        let flusher_join = self.flusher_join;
         tokio::task::spawn_blocking(move || {
-            join.join()
-                .map_err(|_| CoreError::Internal("disk writer thread panicked".to_owned()))?
-                .map_err(CoreError::DiskIo)
+            let final_res = writer_join
+                .join()
+                .map_err(|_| CoreError::Internal("disk writer thread panicked".to_owned()))?;
+            let flush_res = flusher_join
+                .join()
+                .map_err(|_| CoreError::Internal("disk flusher thread panicked".to_owned()))?;
+            // Preserve writer root-cause errors (e.g. ENOSPC) first, then require
+            // final `sync_data()` success before claiming offsets are durable.
+            let final_tuples = final_res.map_err(CoreError::DiskIo)?;
+            flush_res.map_err(CoreError::DiskIo)?;
+            Ok(final_tuples)
         })
         .await
         .map_err(|e| CoreError::Internal(format!("spawn_blocking failed: {e}")))?
@@ -128,9 +162,9 @@ pub fn spawn_disk_writer(
         .truncate(truncate_fresh)
         .open(part_path)?;
 
-    // Windows parity: mark the `.dlmpart` sparse BEFORE extending its length,
-    // so `set_len` preallocation does not commit real clusters on NTFS.
-    // Best-effort: FAT/exFAT volumes do not support sparse files.
+    // Windows parity: mark `.dlmpart` sparse BEFORE extending length so
+    // `set_len` does not commit real clusters on NTFS. Best-effort only
+    // (FAT32/exFAT do not support sparse files).
     #[cfg(windows)]
     let _ = make_sparse(&file);
 
@@ -141,26 +175,37 @@ pub fn spawn_disk_writer(
         }
     }
 
+    let sync_file = file.try_clone()?;
     let (tx, mut rx) = mpsc::channel::<WriterMsg>(channel_capacity.max(8));
+    let (sync_tx, sync_rx) = std_mpsc::sync_channel::<FlushReq>(1);
+
+    let flusher_join = std::thread::Builder::new()
+        .name("seaway-disk-flusher".to_owned())
+        .spawn(move || flusher_loop(&sync_file, &sync_rx))
+        .map_err(CoreError::DiskIo)?;
 
-    let join = std::thread::Builder::new()
-        .name("dlm-disk-writer".to_owned())
-        .spawn(move || writer_loop(&file, &mut rx, initial_flushed))
+    let writer_join = std::thread::Builder::new()
+        .name("seaway-disk-writer".to_owned())
+        .spawn(move || writer_loop(&file, &mut rx, sync_tx, initial_flushed))
         .map_err(CoreError::DiskIo)?;
 
-    Ok(DiskWriterHandle { tx, join })
+    Ok(DiskWriterHandle {
+        tx,
+        writer_join,
+        flusher_join,
+    })
 }
 
 fn writer_loop(
     file: &File,
     rx: &mut mpsc::Receiver<WriterMsg>,
+    sync_tx: std_mpsc::SyncSender<FlushReq>,
     initial_flushed: Vec<(u32, u64)>,
-) -> io::Result<Vec<(u32, u64, u32)>> {
+) -> io::Result<Vec<FlushTuple>> {
     let mut states: HashMap<u32, SegFlushState> = initial_flushed
         .into_iter()
         .map(|(idx, flushed)| (idx, SegFlushState::new(flushed)))
         .collect();
-    let mut dirty = false;
 
     while let Some(msg) = rx.blocking_recv() {
         match msg {
@@ -173,45 +218,82 @@ fn writer_loop(
             } => {
                 write_all_at(file, offset, &data)?;
                 let end = offset.saturating_add(data.len() as u64);
-                let state = states
+                states
                     .entry(seg_index)
-                    .or_insert_with(|| SegFlushState::new(seg_start));
-                state.record(offset, end);
-                dirty = true;
+                    .or_insert_with(|| SegFlushState::new(seg_start))
+                    .record(offset, end);
                 // `_lease` drops here, returning RAM budget permit to workers.
             }
             WriterMsg::FlushAndReport { reply } => {
-                let res = if dirty {
-                    file.sync_data().map(|()| {
-                        dirty = false;
-                        drain_report(&mut states)
-                    })
-                } else {
-                    Ok(drain_report(&mut states))
-                };
-                let _ = reply.send(res);
+                // Non-destructive snapshot: NEVER clear `unacked_writes` unless
+                // `sync_tx.try_send()` actually accepts the request.
+                let snapshot: Vec<FlushTuple> = states
+                    .iter()
+                    .filter(|(_, s)| s.unacked_writes > 0)
+                    .map(|(&idx, s)| (idx, s.contig_flushed, s.unacked_writes))
+                    .collect();
+                if snapshot.is_empty() {
+                    let _ = reply.send(Ok(Vec::new()));
+                    continue;
+                }
+                match sync_tx.try_send(FlushReq {
+                    snapshot: snapshot.clone(),
+                    reply,
+                }) {
+                    Ok(()) => {
+                        for (idx, _, acked) in snapshot {
+                            if let Some(st) = states.get_mut(&idx) {
+                                st.unacked_writes = st.unacked_writes.saturating_sub(acked);
+                            }
+                        }
+                    }
+                    Err(std_mpsc::TrySendError::Full(req)) => {
+                        // Previous `sync_data()` still running; retain `unacked_writes`.
+                        let _ = req.reply.send(Ok(Vec::new()));
+                    }
+                    Err(std_mpsc::TrySendError::Disconnected(req)) => {
+                        let _ = req.reply.send(Err(io::Error::new(
+                            io::ErrorKind::BrokenPipe,
+                            "disk flusher thread exited",
+                        )));
+                    }
+                }
             }
         }
     }
 
-    // Final crash-safe barrier before thread exits.
-    if dirty {
-        file.sync_data()?;
-    }
-    Ok(drain_report(&mut states))
+    // Dropping `sync_tx` signals the flusher thread to run its final `sync_data()`.
+    drop(sync_tx);
+
+    Ok(states
+        .into_iter()
+        .map(|(idx, s)| (idx, s.contig_flushed, s.unacked_writes))
+        .collect())
 }
 
-/// Reports each segment's confirmed contiguous offset and resets its
-/// unacked-write counter (every write since the last reply is now acked).
-fn drain_report(states: &mut HashMap<u32, SegFlushState>) -> Vec<(u32, u64, u32)> {
-    states
-        .iter_mut()
-        .map(|(&idx, st)| {
-            let acked = st.unacked_writes;
-            st.unacked_writes = 0;
-            (idx, st.contig_flushed, acked)
-        })
-        .collect()
+fn flusher_loop(sync_file: &File, sync_rx: &std_mpsc::Receiver<FlushReq>) -> io::Result<()> {
+    let mut persistent_err: Option<String> = None;
+
+    while let Ok(req) = sync_rx.recv() {
+        match sync_file.sync_data() {
+            Ok(()) => {
+                let _ = req.reply.send(Ok(req.snapshot));
+            }
+            Err(e) => {
+                persistent_err = Some(e.to_string());
+                let _ = req.reply.send(Err(e));
+            }
+        }
+    }
+
+    // Final crash-safety barrier before `finish()` returns.
+    sync_file.sync_data()?;
+    if let Some(msg) = persistent_err {
+        return Err(io::Error::other(format!(
+            "periodic sync_data failed: {msg}"
+        )));
+    }
+    Ok(())
 }
 
 #[cfg(unix)]
@@ -250,18 +332,20 @@ fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()>
 
 /// Marks an NTFS file as sparse via `FSCTL_SET_SPARSE` so `set_len`
 /// preallocation stays logical instead of committing real disk clusters.
-/// Windows-only; a failure is non-fatal for correctness (callers may ignore).
+/// Windows-only; a failure is non-fatal for correctness.
 #[cfg(windows)]
 fn make_sparse(file: &File) -> io::Result<()> {
     use std::os::windows::io::AsRawHandle;
     use windows_sys::Win32::Foundation::HANDLE;
     use windows_sys::Win32::System::IO::DeviceIoControl;
-    // windows-sys 0.61 moved FSCTL_* into Win32::System::Ioctl.
     use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;
 
+    // MSDN contract: when `lpOverlapped` is NULL, `lpBytesReturned` MUST be non-NULL
+    // even if the control code produces no output data.
+    let mut bytes_returned: u32 = 0;
     #[allow(unsafe_code)]
-    // SAFETY: `file` owns a valid handle; FSCTL_SET_SPARSE takes no input or
-    // output buffers and we do not use an OVERLAPPED (synchronous completion).
+    // SAFETY: `file` owns a valid handle, `bytes_returned` is valid writable storage,
+    // and synchronous mode is used (`lpOverlapped` = NULL).
     let ok = unsafe {
         DeviceIoControl(
             file.as_raw_handle() as HANDLE,
@@ -270,7 +354,7 @@ fn make_sparse(file: &File) -> io::Result<()> {
             0u32,
             std::ptr::null_mut(),
             0u32,
-            std::ptr::null_mut(),
+            &raw mut bytes_returned,
             std::ptr::null_mut(),
         )
     };
@@ -282,24 +366,46 @@ fn make_sparse(file: &File) -> io::Result<()> {
 
 /// Atomically moves `.dlmpart` into its final destination path.
 ///
-/// On Windows this uses `MoveFileExW(REPLACE_EXISTING | WRITE_THROUGH)` with a
-/// bounded retry on sharing violations (antivirus/search-indexer handles),
-/// replacing the old destructive `remove_file`-before-`rename` sequence that
-/// could lose the final file if the process died in between. Cross-device
-/// moves still fall back to copy + `sync_data` + remove.
+/// On Windows this uses `MoveFileExW(REPLACE_EXISTING | WRITE_THROUGH)` with
+/// bounded retries on sharing violations. Cross-device moves copy to a sibling
+/// temporary file, call `sync_data()` on the writable handle (required by Win32
+/// `FlushFileBuffers`), atomically replace `final_path`, and remove `part_path`.
 pub fn finalize_file(part_path: &Path, final_path: &Path) -> io::Result<()> {
     match atomic_replace(part_path, final_path) {
         Ok(()) => Ok(()),
         Err(e) if e.kind() == io::ErrorKind::CrossesDevices => {
-            std::fs::copy(part_path, final_path)?;
-            let copied = File::open(final_path)?;
-            copied.sync_data()?;
-            std::fs::remove_file(part_path)
+            cross_device_replace(part_path, final_path)
         }
         Err(e) => Err(e),
     }
 }
 
+fn cross_device_replace(part_path: &Path, final_path: &Path) -> io::Result<()> {
+    let mut tmp_os = final_path.as_os_str().to_os_string();
+    tmp_os.push(format!(".{}.dlmcopy", std::process::id()));
+    let tmp_path = std::path::PathBuf::from(tmp_os);
+
+    let copy_res = (|| -> io::Result<()> {
+        let mut src = File::open(part_path)?;
+        let mut dst = OpenOptions::new()
+            .create(true)
+            .write(true)
+            .truncate(true)
+            .open(&tmp_path)?;
+        io::copy(&mut src, &mut dst)?;
+        // Sync on the writable handle (`File::open` read-only fails FlushFileBuffers on Windows).
+        dst.sync_data()?;
+        drop(dst);
+        atomic_replace(&tmp_path, final_path)
+    })();
+
+    if let Err(e) = copy_res {
+        let _ = std::fs::remove_file(&tmp_path);
+        return Err(e);
+    }
+    std::fs::remove_file(part_path)
+}
+
 /// Atomic same-filesystem replace of `final_path` with `part_path`.
 fn atomic_replace(part_path: &Path, final_path: &Path) -> io::Result<()> {
     #[cfg(windows)]
@@ -329,7 +435,6 @@ fn atomic_replace(part_path: &Path, final_path: &Path) -> io::Result<()> {
             }
             let err = io::Error::last_os_error();
             if err.raw_os_error() == Some(ERROR_NOT_SAME_DEVICE) {
-                // Let the caller's copy+sync+remove fallback take over.
                 return Err(io::Error::from(io::ErrorKind::CrossesDevices));
             }
             if matches!(
@@ -352,10 +457,10 @@ fn atomic_replace(part_path: &Path, final_path: &Path) -> io::Result<()> {
     }
 }
 
-/// Writes the Windows Mark-of-the-Web (`Zone.Identifier` alternate data
-/// stream) so SmartScreen/Explorer treat downloaded executables and documents
-/// as untrusted Internet Zone (ZoneId=3). Always writes ZoneId=3 even when the
-/// source URLs are omitted (privacy mode); non-NTFS filesystems fail silently.
+/// Writes the Windows Mark-of-the-Web (`Zone.Identifier` alternate data stream)
+/// so SmartScreen/Explorer treat downloaded files as Internet Zone (`ZoneId=3`).
+/// Uses `OsString` (no lossy UTF-8 conversion) and strips URL userinfo
+/// (`user:pass@`) so credentials are never persisted in the ADS.
 #[cfg(windows)]
 pub fn write_zone_identifier(
     final_path: &Path,
@@ -364,16 +469,20 @@ pub fn write_zone_identifier(
 ) {
     use std::fmt::Write as _;
     use std::io::Write as _;
-    let sanitize = |s: &str| s.replace(['\r', '\n', '\0'], "");
+
     let mut content = String::from("[ZoneTransfer]\r\nZoneId=3\r\n");
-    if let Some(r) = referrer_url.map(sanitize).filter(|s| !s.is_empty()) {
+    if let Some(r) = referrer_url.map(sanitize_ads_url).filter(|s| !s.is_empty()) {
         let _ = write!(content, "ReferrerUrl={r}\r\n");
     }
-    if let Some(h) = host_url.map(sanitize).filter(|s| !s.is_empty()) {
+    if let Some(h) = host_url.map(sanitize_ads_url).filter(|s| !s.is_empty()) {
         let _ = write!(content, "HostUrl={h}\r\n");
     }
-    let ads_path = format!("{}:Zone.Identifier:$DATA", final_path.display());
-    if let Ok(mut f) = std::fs::OpenOptions::new()
+
+    let mut ads_os = final_path.as_os_str().to_os_string();
+    ads_os.push(":Zone.Identifier:$DATA");
+    let ads_path = std::path::PathBuf::from(ads_os);
+
+    if let Ok(mut f) = OpenOptions::new()
         .create(true)
         .write(true)
         .truncate(true)
@@ -384,6 +493,19 @@ pub fn write_zone_identifier(
     // Non-NTFS filesystems (FAT32/exFAT) return an error harmlessly; ignore.
 }
 
+#[cfg(windows)]
+fn sanitize_ads_url(raw: &str) -> String {
+    let cleaned = raw.replace(['\r', '\n', '\0'], "");
+    if let Ok(mut parsed) = url::Url::parse(&cleaned)
+        && (!parsed.username().is_empty() || parsed.password().is_some())
+    {
+        let _ = parsed.set_username("");
+        let _ = parsed.set_password(None);
+        return parsed.into();
+    }
+    cleaned
+}
+
 /// No-op on non-Windows platforms.
 #[cfg(not(windows))]
 pub fn write_zone_identifier(
@@ -396,22 +518,67 @@ pub fn write_zone_identifier(
 #[cfg(test)]
 mod tests {
     use super::*;
+    use crate::alloc_budget::BufferBudget;
 
     #[test]
-    fn out_of_order_chunks_coalesce_gap_free() {
+    fn out_of_order_and_overlapping_chunks_coalesce_gap_free() {
         let mut st = SegFlushState::new(0);
-        // Chunk C lands before B: stays pending.
-        st.record(128, 192);
+        st.record(128, 256);
+        st.record(192, 320); // overlaps pending [128, 256)
         assert_eq!(st.contig_flushed, 0);
-        // Chunk A fills the gap and coalesces C.
-        st.record(0, 64);
-        assert_eq!(st.contig_flushed, 64);
-        st.record(64, 128);
-        assert_eq!(st.contig_flushed, 192);
+        st.record(0, 128);
+        // Must drain both [128, 256) AND overlapping [192, 320).
+        assert_eq!(st.contig_flushed, 320);
         assert_eq!(st.unacked_writes, 3);
-        // Duplicate/late chunk below the high-water mark neither moves the
-        // cursor nor records a bogus pending range.
+        // Partial overlap across the current high-water mark advances cleanly.
+        st.record(300, 400);
+        assert_eq!(st.contig_flushed, 400);
+        assert_eq!(st.unacked_writes, 4);
+        // Stale duplicate below high-water mark does not move cursor backward.
         st.record(0, 32);
-        assert_eq!(st.contig_flushed, 192);
+        assert_eq!(st.contig_flushed, 400);
+    }
+
+    #[tokio::test]
+    async fn flusher_full_never_leaks_unacked_writes() -> Result<(), Box<dyn std::error::Error>> {
+        let dir = tempfile::tempdir()?;
+        let part = dir.path().join("t.dlmpart");
+        let handle = spawn_disk_writer(&part, Some(1024), true, 16, vec![(0, 0)])?;
+        let g = BufferBudget::new(1024 * 1024);
+        let j = BufferBudget::new(1024 * 1024);
+
+        let mut total_acked = 0u32;
+        let mut last_contig = 0u64;
+        for i in 0..8u64 {
+            let Some(lease) = BufferBudget::acquire_pair(&g, &j, 128).await else {
+                return Err("budget acquire failed".into());
+            };
+            handle
+                .tx
+                .send(WriterMsg::Write {
+                    seg_index: 0,
+                    seg_start: 0,
+                    offset: i * 128,
+                    data: Bytes::from(vec![0xABu8; 128]),
+                    _lease: lease,
+                })
+                .await?;
+            let rx = handle.start_flush().await?;
+            if let Ok(Ok(updates)) = rx.await {
+                for (_, c, acks) in updates {
+                    last_contig = last_contig.max(c);
+                    total_acked = total_acked.saturating_add(acks);
+                }
+            }
+        }
+
+        let rem = handle.finish().await?;
+        for (_, c, acks) in rem {
+            last_contig = last_contig.max(c);
+            total_acked = total_acked.saturating_add(acks);
+        }
+        assert_eq!(total_acked, 8);
+        assert_eq!(last_contig, 1024);
+        Ok(())
     }
 }
diff --git a/crates/dlm-core/src/task.rs b/crates/dlm-core/src/task.rs
index 13637ec..2e9dfbb 100644
--- a/crates/dlm-core/src/task.rs
+++ b/crates/dlm-core/src/task.rs
@@ -1,11 +1,11 @@
 //! Full lifecycle orchestrator for a single download job.
-//! Coordinates probe -> prealloc -> workers -> periodic `sync_data` checkpoint ->
+//! Coordinates cancelable probe -> prealloc -> workers -> periodic `sync_data` checkpoint ->
 //! finalization -> optional checksum verification.
 
 use crate::alloc_budget::BufferBudget;
 use crate::checksum::verify_file_checksum;
 use crate::config::{EngineConfig, JobSpec};
-use crate::disk_writer::{finalize_file, spawn_disk_writer, write_zone_identifier};
+use crate::disk_writer::{FlushReplyRx, finalize_file, spawn_disk_writer, write_zone_identifier};
 use crate::error::CoreError;
 use crate::host_policy::HostPolicyRegistry;
 use crate::http_client::HttpClient;
@@ -22,6 +22,8 @@ use std::sync::{Arc, Mutex};
 use tokio::sync::watch;
 use tokio::task::JoinSet;
 
+const MAX_MIRRORS: usize = 16;
+
 #[derive(Debug, Clone)]
 pub struct CheckpointPayload {
     pub final_url: String,
@@ -68,7 +70,7 @@ pub enum JobOutcome {
     },
 }
 
-/// Trait implemented by `dlm-daemon` or `dlm-cli` to persist checkpoints & emit UI ticks.
+/// Trait implemented by `dlm-daemon` or `dlm-cli` to persist checkpoints and emit UI ticks.
 pub trait JobCallbacks: Send + Sync + 'static {
     fn on_state(
         &self,
@@ -81,6 +83,18 @@ pub trait JobCallbacks: Send + Sync + 'static {
     fn on_checkpoint(&self, checkpoint: CheckpointPayload);
 }
 
+struct PlannedJob {
+    final_url: String,
+    total_bytes: Option<u64>,
+    supports_ranges: bool,
+    etag: Option<String>,
+    etag_is_strong: bool,
+    last_modified: Option<String>,
+    mime_type: Option<String>,
+    truncate_fresh: bool,
+    planner: SegmentPlanner,
+}
+
 // Nine contextual inputs are inherent to a full download job; grouping them
 // behind a struct would obscure the call sites without improving safety.
 #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
@@ -95,70 +109,45 @@ pub async fn run_job(
     mut cancel: watch::Receiver<bool>,
     callbacks: Arc<dyn JobCallbacks>,
 ) -> JobOutcome {
-    // Step 1: Probe remote resource (unless resuming with verified metadata).
-    let (
-        final_url_str,
-        total_bytes,
-        supports_ranges,
-        etag,
-        etag_is_strong,
-        last_modified,
-        mime_type,
-        truncate_fresh,
-        planner,
-    ) = if let Some(res) = spec.resume.clone() {
-        let can_use_snap = res.supports_ranges && spec.part_path.exists();
-        if can_use_snap {
-            if let Ok(p) = SegmentPlanner::from_snapshot(
-                res.total_bytes,
-                res.segments,
-                config.min_split_bytes,
-                config.segment_align_bytes,
-            ) {
-                (
-                    res.final_url,
-                    Some(res.total_bytes),
-                    true,
-                    res.etag,
-                    res.etag_is_strong,
-                    res.last_modified,
-                    None,
-                    false,
-                    p,
-                )
-            } else {
-                let p = SegmentPlanner::new_fresh(
-                    Some(res.total_bytes),
-                    spec.max_connections,
-                    config.min_split_bytes,
-                    config.segment_align_bytes,
-                );
-                (
-                    res.final_url,
-                    Some(res.total_bytes),
-                    true,
-                    res.etag,
-                    res.etag_is_strong,
-                    res.last_modified,
-                    None,
-                    true,
-                    p,
-                )
-            }
-        } else {
-            // Re-probe fresh because server does not support resume or `.dlmpart` is missing.
-            match probe_and_plan(&config, &client, &spec, callbacks.as_ref()).await {
-                Ok(v) => v,
-                Err(outcome) => return *outcome,
-            }
-        }
-    } else {
-        match probe_and_plan(&config, &client, &spec, callbacks.as_ref()).await {
-            Ok(v) => v,
-            Err(outcome) => return *outcome,
-        }
+    // Capture initial cancel state before probing so a pre-cancelled job never
+    // creates or truncates `.dlmpart`, while preserving an existing resumable
+    // snapshot so `commit_checkpoint` never wipes saved segments.
+    if *cancel.borrow_and_update() {
+        return paused_outcome_preserving_resume(&spec);
+    }
+
+    // Step 1: Resume from validated snapshot (only if `.dlmpart` is a regular file
+    // exactly `total_bytes` long) or perform a cancelable probe.
+    let planned = match plan_job(&config, &client, &spec, callbacks.as_ref(), &mut cancel).await {
+        Ok(p) => p,
+        Err(outcome) => return *outcome,
     };
 
+    if *cancel.borrow_and_update() {
+        return JobOutcome::Paused {
+            checkpoint: CheckpointPayload {
+                final_url: planned.final_url,
+                total_bytes: planned.total_bytes,
+                supports_ranges: planned.supports_ranges,
+                etag: planned.etag,
+                etag_is_strong: planned.etag_is_strong,
+                last_modified: planned.last_modified,
+                mime_type: planned.mime_type,
+                segments: planned.planner.snapshot(),
+            },
+        };
+    }
+
+    let final_url_str = planned.final_url;
+    let total_bytes = planned.total_bytes;
+    let supports_ranges = planned.supports_ranges;
+    let etag = planned.etag;
+    let etag_is_strong = planned.etag_is_strong;
+    let last_modified = planned.last_modified;
+    let mime_type = planned.mime_type;
+    let truncate_fresh = planned.truncate_fresh;
+    let planner = planned.planner;
+
     let final_url = match HttpClient::validate_url(&final_url_str) {
         Ok(u) => u,
         Err(e) => {
@@ -173,34 +162,17 @@ pub async fn run_job(
         .unwrap_or_default()
         .to_ascii_lowercase();
 
-    // Wave 2: validate mirrors up front and build the health-scored failover
-    // pool. Bytes must never be mixed from a mismatched file, so every mirror
-    // is checked against `expected_total` at request-validation time.
-    let mirror_pool = if spec.mirrors.is_empty() {
-        None
-    } else {
-        if spec.mirrors.len() > 16 {
-            tracing::warn!(
-                count = spec.mirrors.len(),
-                "more than 16 mirrors configured; only the first 16 participate in failover"
-            );
-        }
-        let mut extras = Vec::with_capacity(spec.mirrors.len().min(16));
-        for m in spec.mirrors.iter().take(16) {
-            match HttpClient::validate_url(m) {
-                Ok(u) => extras.push(u),
-                Err(e) => {
-                    return JobOutcome::Failed {
-                        error: CoreError::InvalidUrl(format!("invalid mirror URL `{m}`: {e}")),
-                        checkpoint: None,
-                    };
-                }
-            }
+    let mirror_pool = match build_mirror_pool(&final_url, &spec.mirrors) {
+        Ok(pool) => pool,
+        Err(e) => {
+            return JobOutcome::Failed {
+                error: e,
+                checkpoint: None,
+            };
         }
-        Some(MirrorPool::new(final_url.clone(), extras))
     };
 
-    // Strong ETag preferred for If-Range; fall back to Last-Modified (RFC 9110 §13.1.5).
+    // Strong `ETag` preferred for `If-Range`; fall back to `Last-Modified` (RFC 9110 §13.1.5).
     let if_range_value = if etag_is_strong {
         etag.as_deref().and_then(|e| HeaderValue::from_str(e).ok())
     } else {
@@ -216,8 +188,6 @@ pub async fn run_job(
     };
 
     let make_checkpoint = |p: &Arc<Mutex<SegmentPlanner>>| -> Result<CheckpointPayload, CoreError> {
-        // Mutex poisoning here means a worker panicked mid-download: surface it
-        // to the caller instead of silently emitting an empty checkpoint.
         let segs = p
             .lock()
             .map(|g| g.snapshot())
@@ -241,6 +211,9 @@ pub async fn run_job(
         mime_type.as_deref(),
     );
 
+    // Compute before wrapping in `Arc<Mutex<_>>` so no lock can fail here.
+    let initial_flushed = planner.initial_flushed_map();
+
     // Handle 0-byte file cleanly without spawning network workers.
     if total_bytes == Some(0) {
         let writer = match spawn_disk_writer(
@@ -248,7 +221,7 @@ pub async fn run_job(
             Some(0),
             true,
             config.writer_channel_capacity,
-            planner.initial_flushed_map(),
+            initial_flushed,
         ) {
             Ok(w) => w,
             Err(e) => {
@@ -268,10 +241,6 @@ pub async fn run_job(
     }
 
     let planner = Arc::new(Mutex::new(planner));
-    let initial_flushed = match planner.lock() {
-        Ok(g) => g.initial_flushed_map(),
-        Err(_) => Vec::new(),
-    };
     let writer = match spawn_disk_writer(
         &spec.part_path,
         total_bytes,
@@ -293,13 +262,21 @@ pub async fn run_job(
         spec.user_agent.as_deref(),
         &spec.headers,
     );
-    let job_budget = BufferBudget::new(config.per_job_buffer_budget_bytes);
+    // B4: scale the per-job in-flight buffer with the connection count (BDP-style),
+    // bounded by the global budget (standalone) or half of it (daemon fairness).
+    let max_job_cap = if config.single_job_mode {
+        config.global_buffer_budget_bytes
+    } else {
+        (config.global_buffer_budget_bytes / 2).max(config.per_job_buffer_budget_bytes)
+    };
+    let effective_job_budget_bytes = usize::from(effective_conns)
+        .saturating_mul(2 * 1024 * 1024)
+        .clamp(config.per_job_buffer_budget_bytes, max_job_cap);
+    let job_budget = BufferBudget::new(effective_job_budget_bytes);
     let metrics = Arc::new(JobMetrics::default());
 
-    // P0: fan the external cancel signal and any worker's fatal error into one
-    // internal cancel channel so sibling workers abort immediately instead of
-    // racing on after one of them already hit a fatal error.
-    let (inner_cancel_tx, inner_cancel) = watch::channel(false);
+    // Seed from current external state and fan in fatal worker errors so siblings stop immediately.
+    let (inner_cancel_tx, inner_cancel) = watch::channel(*cancel.borrow_and_update());
 
     let mut workers = JoinSet::new();
     for worker_id in 0..effective_conns {
@@ -323,6 +300,7 @@ pub async fn run_job(
             writer_tx: writer.tx.clone(),
             global_budget: global_budget.clone(),
             job_budget: job_budget.clone(),
+            effective_job_budget_bytes,
             global_limiter: Arc::clone(&global_limiter),
             job_limiter: Arc::clone(&job_limiter),
             host_policy: host_policy.clone(),
@@ -341,16 +319,17 @@ pub async fn run_job(
     checkpoint_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
     let mut estimator = SpeedEstimator::new();
     let mut first_error: Option<CoreError> = None;
+    let mut cancel_closed = false;
+    let mut pending_flush: Option<FlushReplyRx> = None;
 
     while !workers.is_empty() {
         tokio::select! {
             res = workers.join_next() => {
                 match res {
-                    Some(Ok(Ok(()))) => {}
+                    Some(Ok(Ok(()) | Err(CoreError::Cancelled))) => {}
                     Some(Ok(Err(err))) => {
                         if first_error.is_none() {
                             first_error = Some(err);
-                            // P0: abort sibling workers immediately on fatal error.
                             let _ = inner_cancel_tx.send(true);
                         }
                     }
@@ -366,43 +345,74 @@ pub async fn run_job(
             _ = progress_tick.tick() => {
                 estimator.record(metrics.drain_received());
                 let speed = estimator.sample();
-                let (downloaded, active, segs) = match planner.lock() {
-                    Ok(g) => (g.total_dispatched(), g.active_worker_count(), g.snapshot()),
-                    Err(_) => (0, 0, Vec::new()),
-                };
-                callbacks.on_progress(ProgressTick {
-                    state: JobState::Downloading,
-                    downloaded_bytes: downloaded,
-                    total_bytes,
-                    speed_bps: speed,
-                    eta_seconds: SpeedEstimator::eta_seconds(speed, downloaded, total_bytes),
-                    active_connections: active,
-                    segments: segs,
-                });
+                let snapshot = planner
+                    .lock()
+                    .map(|g| (g.total_dispatched(), g.active_worker_count(), g.snapshot()));
+                match snapshot {
+                    Ok((downloaded, active, segs)) => {
+                        callbacks.on_progress(ProgressTick {
+                            state: JobState::Downloading,
+                            downloaded_bytes: downloaded,
+                            total_bytes,
+                            speed_bps: speed,
+                            eta_seconds: SpeedEstimator::eta_seconds(speed, downloaded, total_bytes),
+                            active_connections: active,
+                            segments: segs,
+                        });
+                    }
+                    Err(_) => {
+                        if first_error.is_none() {
+                            first_error = Some(CoreError::Internal("segment planner mutex poisoned".to_owned()));
+                            let _ = inner_cancel_tx.send(true);
+                        }
+                    }
+                }
+            }
+            _ = checkpoint_tick.tick(), if pending_flush.is_none() => {
+                if let Ok(rx) = writer.start_flush().await {
+                    pending_flush = Some(rx);
+                }
             }
-            _ = checkpoint_tick.tick() => {
-                if let Ok(flushed) = writer.flush_and_report().await {
+            flush_done = async {
+                match pending_flush.as_mut() {
+                    Some(rx) => rx.await,
+                    None => std::future::pending().await,
+                }
+            }, if pending_flush.is_some() => {
+                pending_flush = None;
+                if let Ok(Ok(flushed)) = flush_done
+                    && !flushed.is_empty()
+                {
                     if let Ok(mut g) = planner.lock() {
                         g.apply_flushed(&flushed);
                     }
-                    match make_checkpoint(&planner) {
-                        Ok(cp) => callbacks.on_checkpoint(cp),
-                        Err(e) => {
-                            tracing::error!(error = %e, "checkpoint skipped: planner mutex poisoned");
-                        }
+                    if let Ok(cp) = make_checkpoint(&planner) {
+                        callbacks.on_checkpoint(cp);
                     }
                 }
             }
-            _ = cancel.changed() => {
-                // P0: forward external pause/shutdown into the workers' channel.
-                if *cancel.borrow() {
-                    let _ = inner_cancel_tx.send(true);
+            cancel_res = cancel.changed(), if !cancel_closed => {
+                match cancel_res {
+                    Ok(()) => {
+                        if *cancel.borrow_and_update() {
+                            let _ = inner_cancel_tx.send(true);
+                        }
+                    }
+                    // Sender dropped: disable branch so `select!` never busy-spins.
+                    Err(_) => cancel_closed = true,
                 }
             }
         }
     }
 
-    // Drain writer cleanly & issue final `sync_data()` barrier.
+    // Drain the outstanding non-blocking flush, then run the final barrier.
+    if let Some(rx) = pending_flush
+        && let Ok(Ok(flushed)) = rx.await
+        && !flushed.is_empty()
+        && let Ok(mut g) = planner.lock()
+    {
+        g.apply_flushed(&flushed);
+    }
     let final_flushed = match writer.finish().await {
         Ok(f) => f,
         Err(e) => {
@@ -414,7 +424,13 @@ pub async fn run_job(
     };
     if let Ok(mut g) = planner.lock() {
         g.apply_flushed(&final_flushed);
+    } else {
+        return JobOutcome::Failed {
+            error: CoreError::Internal("segment planner mutex poisoned".to_owned()),
+            checkpoint: None,
+        };
     }
+
     let cp = match make_checkpoint(&planner) {
         Ok(cp) => cp,
         Err(e) => {
@@ -440,75 +456,171 @@ pub async fn run_job(
         };
     }
 
-    if *cancel.borrow() {
-        return JobOutcome::Paused { checkpoint: cp };
-    }
-
     let (all_flushed, total_done) = match planner.lock() {
         Ok(g) => (g.all_flushed(), g.total_flushed()),
         Err(_) => {
             return JobOutcome::Failed {
-                error: CoreError::Internal("planner mutex poisoned".to_owned()),
+                error: CoreError::Internal("segment planner mutex poisoned".to_owned()),
                 checkpoint: Some(cp),
             };
         }
     };
 
-    if !all_flushed {
-        return JobOutcome::Failed {
-            error: CoreError::Internal("workers exited before all segments flushed".to_owned()),
-            checkpoint: Some(cp),
-        };
+    // If every segment finished and flushed safely before exit, complete instead of pausing at 100%.
+    if all_flushed {
+        return finish_and_verify(
+            &spec,
+            final_url_str,
+            total_done,
+            cp.segments,
+            callbacks.as_ref(),
+        )
+        .await;
     }
 
-    finish_and_verify(
-        &spec,
-        final_url_str,
-        total_done,
-        cp.segments,
-        callbacks.as_ref(),
-    )
-    .await
+    if *cancel.borrow_and_update() {
+        return JobOutcome::Paused { checkpoint: cp };
+    }
+
+    JobOutcome::Failed {
+        error: CoreError::Internal("workers exited before all segments flushed".to_owned()),
+        checkpoint: Some(cp),
+    }
+}
+
+fn build_mirror_pool(
+    primary: &url::Url,
+    raw_mirrors: &[String],
+) -> Result<Option<MirrorPool>, CoreError> {
+    if raw_mirrors.is_empty() {
+        return Ok(None);
+    }
+    if raw_mirrors.len() > MAX_MIRRORS {
+        tracing::warn!(
+            count = raw_mirrors.len(),
+            max = MAX_MIRRORS,
+            "more than {MAX_MIRRORS} mirrors configured; only the first {MAX_MIRRORS} participate in failover"
+        );
+    }
+    let mut extras = Vec::with_capacity(raw_mirrors.len().min(MAX_MIRRORS));
+    for m in raw_mirrors.iter().take(MAX_MIRRORS) {
+        match HttpClient::validate_url(m) {
+            Ok(u) => extras.push(u),
+            Err(e) => {
+                return Err(CoreError::InvalidUrl(format!(
+                    "invalid mirror URL `{m}`: {e}"
+                )));
+            }
+        }
+    }
+    Ok(Some(MirrorPool::new(primary.clone(), extras)))
+}
+
+async fn plan_job(
+    config: &EngineConfig,
+    client: &HttpClient,
+    spec: &JobSpec,
+    callbacks: &dyn JobCallbacks,
+    cancel: &mut watch::Receiver<bool>,
+) -> Result<PlannedJob, Box<JobOutcome>> {
+    if let Some(res) = spec.resume.clone() {
+        let part_len_ok = std::fs::metadata(&spec.part_path)
+            .is_ok_and(|m| m.is_file() && m.len() == res.total_bytes);
+        if res.supports_ranges && part_len_ok {
+            let has_validator = (res.etag_is_strong && res.etag.is_some())
+                || res.last_modified.is_some()
+                || spec.expected_checksum.is_some();
+            if !has_validator {
+                tracing::warn!(
+                    url = %res.final_url,
+                    "resuming without strong ETag, Last-Modified, or expected checksum; same-size remote changes cannot be detected"
+                );
+            }
+            let (truncate_fresh, planner) = match SegmentPlanner::from_snapshot(
+                res.total_bytes,
+                res.segments,
+                config.min_split_bytes,
+                config.segment_align_bytes,
+            ) {
+                Ok(p) => (false, p),
+                Err(_) => (
+                    true,
+                    SegmentPlanner::new_fresh(
+                        Some(res.total_bytes),
+                        spec.max_connections,
+                        config.min_split_bytes,
+                        config.segment_align_bytes,
+                    ),
+                ),
+            };
+            return Ok(PlannedJob {
+                final_url: res.final_url,
+                total_bytes: Some(res.total_bytes),
+                supports_ranges: true,
+                etag: res.etag,
+                etag_is_strong: res.etag_is_strong,
+                last_modified: res.last_modified,
+                mime_type: None,
+                truncate_fresh,
+                planner,
+            });
+        }
+    }
+
+    probe_cancelable(config, client, spec, callbacks, cancel).await
+}
+
+async fn probe_cancelable(
+    config: &EngineConfig,
+    client: &HttpClient,
+    spec: &JobSpec,
+    callbacks: &dyn JobCallbacks,
+    cancel: &mut watch::Receiver<bool>,
+) -> Result<PlannedJob, Box<JobOutcome>> {
+    let mut fut = Box::pin(probe_and_plan(config, client, spec, callbacks));
+    let mut cancel_closed = false;
+
+    loop {
+        tokio::select! {
+            res = &mut fut => return res,
+            c = cancel.changed(), if !cancel_closed => {
+                match c {
+                    Ok(()) if *cancel.borrow_and_update() => {
+                        return Err(Box::new(empty_paused_outcome(&spec.url)));
+                    }
+                    Ok(()) => {}
+                    Err(_) => cancel_closed = true,
+                }
+            }
+        }
+    }
 }
 
-#[allow(clippy::type_complexity)]
 async fn probe_and_plan(
     config: &EngineConfig,
     client: &HttpClient,
     spec: &JobSpec,
     callbacks: &dyn JobCallbacks,
-) -> Result<
-    (
-        String,
-        Option<u64>,
-        bool,
-        Option<String>,
-        bool,
-        Option<String>,
-        Option<String>,
-        bool,
-        SegmentPlanner,
-    ),
-    Box<JobOutcome>,
-> {
-    callbacks.on_state(JobState::Probing, &spec.url, None, None);
-    let probe = match probe_url(
-        client,
-        &spec.url,
-        spec.referer.as_deref(),
-        spec.user_agent.as_deref(),
-        &spec.headers,
-        spec.filename_hint.as_deref(),
-    )
-    .await
-    {
-        Ok(p) => p,
-        Err(e) => {
-            return Err(Box::new(JobOutcome::Failed {
+) -> Result<PlannedJob, Box<JobOutcome>> {
+    let probe = if let Some(existing) = spec.initial_probe.clone() {
+        existing
+    } else {
+        callbacks.on_state(JobState::Probing, &spec.url, None, None);
+        probe_url(
+            client,
+            &spec.url,
+            spec.referer.as_deref(),
+            spec.user_agent.as_deref(),
+            &spec.headers,
+            spec.filename_hint.as_deref(),
+        )
+        .await
+        .map_err(|e| {
+            Box::new(JobOutcome::Failed {
                 error: e,
                 checkpoint: None,
-            }));
-        }
+            })
+        })?
     };
 
     if probe.needs_browser_auth {
@@ -534,17 +646,56 @@ async fn probe_and_plan(
         config.segment_align_bytes,
     );
 
-    Ok((
-        probe.final_url,
-        probe.total_bytes,
-        probe.supports_ranges,
-        probe.etag,
-        probe.etag_is_strong,
-        probe.last_modified,
-        probe.mime_type,
-        true,
+    Ok(PlannedJob {
+        final_url: probe.final_url,
+        total_bytes: probe.total_bytes,
+        supports_ranges: probe.supports_ranges,
+        etag: probe.etag,
+        etag_is_strong: probe.etag_is_strong,
+        last_modified: probe.last_modified,
+        mime_type: probe.mime_type,
+        truncate_fresh: true,
         planner,
-    ))
+    })
+}
+
+fn empty_paused_outcome(url: &str) -> JobOutcome {
+    JobOutcome::Paused {
+        checkpoint: CheckpointPayload {
+            final_url: url.to_owned(),
+            total_bytes: None,
+            supports_ranges: false,
+            etag: None,
+            etag_is_strong: false,
+            last_modified: None,
+            mime_type: None,
+            segments: Vec::new(),
+        },
+    }
+}
+
+/// A pre-cancelled job with a resumable on-disk snapshot must report the saved
+/// segments; otherwise `commit_checkpoint` would wipe them (`DELETE FROM segments`).
+fn paused_outcome_preserving_resume(spec: &JobSpec) -> JobOutcome {
+    if let Some(res) = &spec.resume
+        && res.supports_ranges
+        && std::fs::metadata(&spec.part_path)
+            .is_ok_and(|m| m.is_file() && m.len() == res.total_bytes)
+    {
+        return JobOutcome::Paused {
+            checkpoint: CheckpointPayload {
+                final_url: res.final_url.clone(),
+                total_bytes: Some(res.total_bytes),
+                supports_ranges: true,
+                etag: res.etag.clone(),
+                etag_is_strong: res.etag_is_strong,
+                last_modified: res.last_modified.clone(),
+                mime_type: None,
+                segments: res.segments.clone(),
+            },
+        };
+    }
+    empty_paused_outcome(&spec.url)
 }
 
 async fn finish_and_verify(
@@ -575,8 +726,8 @@ async fn finish_and_verify(
             checkpoint: None,
         };
     }
-    // Windows Mark-of-the-Web: ZoneId=3 always; source URLs recorded for the
-    // "show file origin" UI (stripped of CR/LF by the writer itself).
+    // Windows Mark-of-the-Web: `ZoneId=3` always; source URLs recorded for
+    // Explorer/SmartScreen (stripped of CR/LF inside the writer).
     write_zone_identifier(
         &spec.final_path,
         Some(final_url.as_str()),
diff --git a/crates/dlm-core/src/worker.rs b/crates/dlm-core/src/worker.rs
index dd2d1f5..e49f38f 100644
--- a/crates/dlm-core/src/worker.rs
+++ b/crates/dlm-core/src/worker.rs
@@ -1,10 +1,11 @@
 //! Single range worker loop: acquires work/stolen/raced segments, enforces `206` +
-//! `Content-Range`, acquires bounded RAM permits, obeys global/per-job speed
-//! limiters, fails over across mirrors, and retries cleanly.
+//! `Content-Range`, coalesces bulk reads for lower syscall/lock overhead while
+//! keeping speculative races instant, acquires bounded RAM permits, obeys
+//! global/per-job speed limiters, fails over across mirrors, and retries cleanly.
 //!
-//! Wave 1: Engine v2 flow (`WorkAssignment`, `claim_write_at`, per-worker EWMA
-//! speed feeding speed-weighted splits, no retries for failed racers).
-//! Wave 2: health-scored mirror failover with cross-origin credential stripping.
+//! Engine v2 flow: `WorkAssignment`, `claim_write_at`, per-worker EWMA speed
+//! feeding speed-weighted splits, atomic race takeover, and health-scored
+//! `MirrorPool` failover with cross-origin credential and `If-Range` scoping.
 
 use crate::alloc_budget::BufferBudget;
 use crate::auth_detect::check_needs_browser_auth;
@@ -19,6 +20,7 @@ use crate::mirrors::MirrorPool;
 use crate::probe::parse_content_range;
 use crate::retry::{backoff_delay, parse_retry_after};
 use crate::segmenter::{AcquireKind, SegmentPlanner, WorkAssignment, WriteDisposition};
+use bytes::BytesMut;
 use reqwest::header::{CONTENT_RANGE, HeaderMap, HeaderValue, IF_RANGE, RANGE};
 use reqwest::{Method, StatusCode};
 use std::sync::{Arc, Mutex};
@@ -29,6 +31,11 @@ use url::Url;
 /// Connect timeout cap for `AcquireKind::Race` hedge connections: a racer that
 /// cannot even connect within 5 s is useless; the primary keeps retrying.
 const RACE_CONNECT_CAP: Duration = Duration::from_secs(5);
+/// Lower bound for adaptive worker coalescing (keeps low-`--limit` transfers smooth).
+const MIN_BATCH_BYTES: usize = 32 * 1024;
+/// Ignore EWMA samples whose elapsed window exceeded this gap (prevents retry/sleep
+/// pauses from dragging measured throughput down to near zero).
+const MAX_EWMA_GAP_SECS: f64 = 5.0;
 
 pub struct WorkerContext {
     pub config: EngineConfig,
@@ -45,6 +52,8 @@ pub struct WorkerContext {
     pub writer_tx: mpsc::Sender<WriterMsg>,
     pub global_budget: BufferBudget,
     pub job_budget: BufferBudget,
+    /// Scaled per-job in-flight budget (B4); feeds adaptive coalescing targets.
+    pub effective_job_budget_bytes: usize,
     pub global_limiter: Arc<SpeedLimiter>,
     pub job_limiter: Arc<SpeedLimiter>,
     pub host_policy: HostPolicyRegistry,
@@ -52,7 +61,7 @@ pub struct WorkerContext {
     pub cancel: watch::Receiver<bool>,
     /// Per-worker EWMA throughput feeding speed-weighted splits (Engine v2).
     pub worker_speed: WorkerSpeed,
-    /// Health-scored mirror pool (`None` = single-URL job, legacy behavior).
+    /// Health-scored mirror pool (`None` = single-URL job).
     pub mirrors: Option<MirrorPool>,
     /// Job-level connection ceiling (from `JobSpec::max_connections`); seeds
     /// the host-policy lookup instead of a hardcoded global cap.
@@ -66,6 +75,12 @@ impl std::fmt::Debug for WorkerContext {
             .field("host", &self.host)
             .field("filename", &self.filename)
             .field("supports_ranges", &self.supports_ranges)
+            .field("force_http1", &self.force_http1)
+            .field("max_connections", &self.max_connections)
+            .field(
+                "effective_job_budget_bytes",
+                &self.effective_job_budget_bytes,
+            )
             .field("expected_total", &self.expected_total)
             .finish_non_exhaustive()
     }
@@ -95,9 +110,20 @@ impl WorkerSpeed {
         }
     }
 
+    /// Resets the sampling clock after a backoff sleep or new segment open so
+    /// idle time never poisons the EWMA speed estimate.
+    fn reset_window(&mut self) {
+        self.bytes_since = 0;
+        self.last_sample = Instant::now();
+    }
+
     fn record(&mut self, bytes: u64) {
         self.bytes_since = self.bytes_since.saturating_add(bytes);
         let elapsed = self.last_sample.elapsed().as_secs_f64();
+        if elapsed > MAX_EWMA_GAP_SECS {
+            self.reset_window();
+            return;
+        }
         if elapsed >= 0.2 {
             let inst = self.bytes_since as f64 / elapsed;
             self.bytes_since = 0;
@@ -111,9 +137,48 @@ impl WorkerSpeed {
     }
 }
 
-pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), CoreError> {
-    #![allow(clippy::too_many_lines)]
+struct StreamErr {
+    err: CoreError,
+    progressed_to: u64,
+    retry_after: Option<Duration>,
+    mirror_idx: Option<usize>,
+    took_over: bool,
+}
+
+impl StreamErr {
+    fn plain(err: CoreError, progressed_to: u64, mirror_idx: Option<usize>) -> Self {
+        Self {
+            err,
+            progressed_to,
+            retry_after: None,
+            mirror_idx,
+            took_over: false,
+        }
+    }
+}
+
+struct OpenedSegment {
+    resp: reqwest::Response,
+    mirror_idx: Option<usize>,
+    is_primary_origin: bool,
+}
 
+struct BodyState {
+    cur: u64,
+    is_racing: bool,
+    took_over: bool,
+    received_any: bool,
+    target: usize,
+    acc: BytesMut,
+    mirror_idx: Option<usize>,
+}
+
+enum FlushStatus {
+    Continue,
+    Stop,
+}
+
+pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), CoreError> {
     let mut active_cap_hint = ctx
         .host_policy
         .effective_connections(&ctx.host, ctx.max_connections);
@@ -134,93 +199,21 @@ pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), Cor
                 ctx.worker_speed.ewma_bps,
             )
         };
-
         let Some(wa) = work else {
             return Ok(());
         };
-        let is_race = wa.kind == AcquireKind::Race;
 
-        let mut attempt = 0u32;
-        let mut cur_offset = wa.start_offset;
-        let result: Result<(), CoreError> = loop {
-            if *ctx.cancel.borrow() {
-                break Ok(());
-            }
-
-            // Re-read the live segment end on every attempt: a retried segment
-            // must never re-request a tail that was stolen by a split.
-            let end_now = {
-                let planner = ctx.planner.lock().map_err(|_| {
-                    CoreError::Internal("segment planner mutex poisoned".to_owned())
-                })?;
-                planner.segment_end(wa.seg_index)
-            };
-
-            let step = stream_segment(&mut ctx, &wa, cur_offset, end_now, is_race).await;
-
-            match step {
-                Ok(new_offset) => {
-                    let _ = new_offset;
-                    break Ok(());
-                }
-                Err((err, progressed_to, retry_after)) => {
-                    if matches!(err, CoreError::Cancelled) {
-                        break Ok(());
-                    }
-                    // Racers never retry: a failed hedge simply goes back to
-                    // `acquire_work`; only the primary owns retry/backoff.
-                    if is_race {
-                        break Err(err);
-                    }
-                    if progressed_to > cur_offset {
-                        cur_offset = progressed_to;
-                        attempt = 0; // reset retry counter when making real forward progress
-                    } else {
-                        attempt = attempt.saturating_add(1);
-                    }
-
-                    // P0: a non-range server cannot resume mid-body. Retrying after
-                    // any forward progress would re-receive the body from byte 0 and
-                    // overwrite the part file, so fail the job instead of retrying.
-                    if !ctx.supports_ranges && cur_offset > 0 {
-                        break Err(err);
-                    }
-
-                    if matches!(err, CoreError::HttpStatus(429 | 503)) {
-                        active_cap_hint = ctx
-                            .host_policy
-                            .record_rate_limit(&ctx.host, active_cap_hint);
-                    }
-
-                    if !err.is_retryable() || attempt > ctx.config.max_retries_per_segment {
-                        break Err(err);
-                    }
-
-                    ctx.metrics.add_retry();
-                    let wait = backoff_delay(attempt, retry_after);
-                    tracing::debug!(
-                        worker = worker_id,
-                        seg = wa.seg_index,
-                        attempt,
-                        wait_ms = wait.as_millis() as u64,
-                        "retrying segment after error: {err}"
-                    );
-                    tokio::select! {
-                        () = tokio::time::sleep(wait) => {}
-                        _ = ctx.cancel.changed() => break Ok(()),
-                    }
-                }
-            }
-        };
+        let mut is_race = wa.kind == AcquireKind::Race;
+        let result =
+            run_assignment(worker_id, &mut ctx, &wa, &mut is_race, &mut active_cap_hint).await;
 
         {
             let mut planner = ctx
                 .planner
                 .lock()
                 .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?;
-            // P0: only mark a non-range stream as finished when it truly ran to
-            // completion; a mid-stream cancel must release the segment so a
-            // later resume can re-run it from the checkpoint.
+            // Only mark a non-range stream finished when it truly ran to completion;
+            // a mid-stream cancel must release the segment so resume restarts cleanly.
             if result.is_ok() && !ctx.supports_ranges && !*ctx.cancel.borrow() {
                 planner.mark_stream_finished(wa.seg_index, wa.worker_uid);
             } else {
@@ -232,8 +225,7 @@ pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), Cor
             if !is_race {
                 return Err(err);
             }
-            // A failed racer must never fail the job: swallow the error,
-            // back off briefly, and look for other work.
+            // A speculative racer that never took ownership must never fail the job.
             ctx.metrics.add_retry();
             tracing::debug!(
                 worker = worker_id,
@@ -248,7 +240,88 @@ pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), Cor
     }
 }
 
-type StreamErr = (CoreError, u64, Option<std::time::Duration>);
+async fn run_assignment(
+    worker_id: u8,
+    ctx: &mut WorkerContext,
+    wa: &WorkAssignment,
+    is_race: &mut bool,
+    active_cap_hint: &mut u8,
+) -> Result<(), CoreError> {
+    let mut attempt = 0u32;
+    let mut cur_offset = wa.start_offset;
+    let mut avoid_mirror: Option<usize> = None;
+
+    loop {
+        if *ctx.cancel.borrow() {
+            return Ok(());
+        }
+        // Re-read the live segment end on every attempt so retries never re-request a stolen tail.
+        let end_now = ctx
+            .planner
+            .lock()
+            .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?
+            .segment_end(wa.seg_index);
+
+        ctx.worker_speed.reset_window();
+        match stream_segment(ctx, wa, cur_offset, end_now, *is_race, avoid_mirror).await {
+            Ok(()) => return Ok(()),
+            Err(se) => {
+                if matches!(se.err, CoreError::Cancelled) {
+                    return Ok(());
+                }
+                // Once a racer claims fresh bytes and evicts the old owner, promote it to
+                // primary so transient drops retry cleanly instead of abandoning the segment.
+                if se.took_over {
+                    *is_race = false;
+                }
+                let failed_on_primary = se.mirror_idx.is_none_or(|idx| idx == 0);
+                // Do not penalize the primary mirror when a speculative racer fails to connect.
+                if let Some(m_idx) = se.mirror_idx
+                    && let Some(pool) = &ctx.mirrors
+                    && (!*is_race || m_idx != 0)
+                {
+                    pool.record_failure(m_idx);
+                    avoid_mirror = Some(m_idx);
+                }
+                if *is_race {
+                    return Err(se.err);
+                }
+                if se.progressed_to > cur_offset {
+                    cur_offset = se.progressed_to;
+                    attempt = 0;
+                } else {
+                    attempt = attempt.saturating_add(1);
+                }
+                // A non-range server cannot resume mid-body; retrying would overwrite from byte 0.
+                if !ctx.supports_ranges && cur_offset > 0 {
+                    return Err(se.err);
+                }
+                if failed_on_primary && matches!(se.err, CoreError::HttpStatus(429 | 503)) {
+                    *active_cap_hint = ctx
+                        .host_policy
+                        .record_rate_limit(&ctx.host, *active_cap_hint);
+                }
+                if !se.err.is_retryable() || attempt > ctx.config.max_retries_per_segment {
+                    return Err(se.err);
+                }
+                ctx.metrics.add_retry();
+                let wait = backoff_delay(attempt, se.retry_after);
+                tracing::debug!(
+                    worker = worker_id,
+                    seg = wa.seg_index,
+                    attempt,
+                    wait_ms = wait.as_millis() as u64,
+                    "retrying segment after error: {}",
+                    se.err
+                );
+                tokio::select! {
+                    () = tokio::time::sleep(wait) => {}
+                    _ = ctx.cancel.changed() => return Ok(()),
+                }
+            }
+        }
+    }
+}
 
 async fn stream_segment(
     ctx: &mut WorkerContext,
@@ -256,124 +329,236 @@ async fn stream_segment(
     start_offset: u64,
     initial_end: Option<u64>,
     is_race: bool,
-) -> Result<u64, StreamErr> {
-    let Some(resp) = open_segment_response(ctx, wa, start_offset, initial_end, is_race).await?
+    avoid_mirror: Option<usize>,
+) -> Result<(), StreamErr> {
+    let Some(opened) =
+        open_segment_response(ctx, wa, start_offset, initial_end, is_race, avoid_mirror).await?
     else {
-        return Ok(start_offset);
+        return Ok(());
     };
-    pump_segment_body(ctx, wa, resp, start_offset).await
+    pump_segment_body(ctx, wa, opened, start_offset, initial_end, is_race).await
 }
 
-/// Sends the (optionally ranged) GET, validates status, `Content-Range`, and
-/// total-size agreement before any body byte is trusted — failing over across
-/// mirrors when the active mirror is unhealthy or serving a different file.
 async fn open_segment_response(
     ctx: &mut WorkerContext,
     wa: &WorkAssignment,
     start_offset: u64,
     initial_end: Option<u64>,
     is_race: bool,
-) -> Result<Option<reqwest::Response>, StreamErr> {
-    let mut extra = HeaderMap::new();
+    initial_avoid: Option<usize>,
+) -> Result<Option<OpenedSegment>, StreamErr> {
     let use_range = ctx.supports_ranges && (start_offset > 0 || initial_end.is_some());
-    // Phase 6 multi-socket mode: ranged segment requests go over the
-    // HTTP/1.1-only client so each worker owns one TCP socket.
     let force_h1 = ctx.force_http1 && use_range;
-    if use_range {
-        let range_val = match initial_end {
-            Some(end) => {
-                if end <= start_offset {
-                    // Nothing left to fetch in this segment; skip the request.
-                    return Ok(None);
-                }
-                format!("bytes={}-{}", start_offset, end - 1)
-            }
-            None => format!("bytes={start_offset}-"),
-        };
-        let hv = HeaderValue::from_str(&range_val)
-            .map_err(|e| (CoreError::Internal(e.to_string()), start_offset, None))?;
-        extra.insert(RANGE, hv);
-        if let Some(ir) = &ctx.if_range_value {
-            extra.insert(IF_RANGE, ir.clone());
-        }
-    }
+    let Some(base_extra) = build_range_headers(use_range, start_offset, initial_end)? else {
+        return Ok(None);
+    };
     let connect_cap = if is_race {
         ctx.config.connect_timeout.min(RACE_CONNECT_CAP)
     } else {
         ctx.config.connect_timeout
     };
 
-    let Some(pool) = ctx.mirrors.clone() else {
-        let fallback_url = ctx.url.clone();
-        let resp = request_one(
-            &ctx.client,
-            &ctx.filename,
-            ctx.expected_total,
-            &mut ctx.cancel,
-            fallback_url,
-            &ctx.base_headers,
-            &extra,
+    if let Some(pool) = ctx.mirrors.clone() {
+        return open_via_mirrors(
+            ctx,
+            wa,
+            &pool,
+            &base_extra,
+            use_range,
             force_h1,
             connect_cap,
             start_offset,
+            initial_avoid,
+            is_race,
         )
-        .await?;
-        return Ok(Some(resp));
-    };
+        .await
+        .map(Some);
+    }
 
-    // Mirror failover loop: rejectable mirror failures (wrong file, hard
-    // connection errors, 5xx) are recorded and the next mirror is tried.
-    let mut avoid: Option<usize> = None;
+    let mut extra = base_extra;
+    if use_range && let Some(ir) = &ctx.if_range_value {
+        extra.insert(IF_RANGE, ir.clone());
+    }
+    let resp = request_one(
+        &ctx.client,
+        &ctx.filename,
+        ctx.expected_total,
+        &mut ctx.cancel,
+        ctx.url.clone(),
+        &ctx.base_headers,
+        &extra,
+        force_h1,
+        connect_cap,
+        start_offset,
+        None,
+    )
+    .await?;
+    Ok(Some(OpenedSegment {
+        resp,
+        mirror_idx: None,
+        is_primary_origin: true,
+    }))
+}
+
+#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
+async fn open_via_mirrors(
+    ctx: &mut WorkerContext,
+    wa: &WorkAssignment,
+    pool: &MirrorPool,
+    base_extra: &HeaderMap,
+    use_range: bool,
+    force_h1: bool,
+    connect_cap: Duration,
+    start_offset: u64,
+    initial_avoid: Option<usize>,
+    is_race: bool,
+) -> Result<OpenedSegment, StreamErr> {
+    let mut avoid = initial_avoid;
+    let mut tried: Vec<usize> = Vec::with_capacity(pool.len());
+    let mut primary_retryable_err: Option<StreamErr> = None;
     let mut last_err: Option<StreamErr> = None;
+
     for _ in 0..pool.len() {
         let (mirror_idx, mirror_url) = pool.pick(avoid);
+        if tried.contains(&mirror_idx) {
+            break;
+        }
+        tried.push(mirror_idx);
+
+        let is_primary = mirror_idx == 0 && same_origin_safe(&ctx.url, &mirror_url);
         let headers = pool.headers_for_mirror(&ctx.base_headers, &mirror_url);
+        let mut extra = base_extra.clone();
+        // Primary `If-Range` ETag applies ONLY to the primary origin; different CDNs
+        // routinely emit distinct strong ETags for identical file bytes.
+        if use_range
+            && is_primary
+            && let Some(ir) = &ctx.if_range_value
+        {
+            extra.insert(IF_RANGE, ir.clone());
+        }
+
         match request_one(
             &ctx.client,
             &ctx.filename,
             ctx.expected_total,
             &mut ctx.cancel,
-            mirror_url.clone(),
+            mirror_url,
             &headers,
             &extra,
             force_h1,
             connect_cap,
             start_offset,
+            Some(mirror_idx),
         )
         .await
         {
-            Ok(resp) => return Ok(Some(resp)),
-            Err((err, _, retry_after)) => {
-                let rejectable = match &err {
-                    CoreError::RemoteFileChanged(_)
-                    | CoreError::TooManyRedirects(_)
-                    | CoreError::Timeout
-                    | CoreError::Network(_) => true,
-                    CoreError::HttpStatus(s) => *s >= 500,
-                    _ => false,
+            Ok(resp) => {
+                return Ok(OpenedSegment {
+                    resp,
+                    mirror_idx: Some(mirror_idx),
+                    is_primary_origin: is_primary,
+                });
+            }
+            Err(se) => {
+                if matches!(se.err, CoreError::Cancelled) {
+                    return Err(se);
+                }
+                if is_primary && se.err.is_retryable() {
+                    primary_retryable_err = Some(StreamErr {
+                        err: se.err,
+                        progressed_to: se.progressed_to,
+                        retry_after: se.retry_after,
+                        mirror_idx: se.mirror_idx,
+                        took_over: se.took_over,
+                    });
+                    // Fail over when another mirror exists; re-create `se` cleanly if returning.
+                    let has_other = tried.len() < pool.len();
+                    if !has_other {
+                        return Err(primary_retryable_err.unwrap_or_else(|| {
+                            StreamErr::plain(
+                                CoreError::Internal("missing primary error".to_owned()),
+                                start_offset,
+                                Some(mirror_idx),
+                            )
+                        }));
+                    }
+                    if !is_race {
+                        pool.record_failure(mirror_idx);
+                    }
+                    avoid = Some(mirror_idx);
+                    continue;
+                }
+                let has_other = tried.len() < pool.len();
+                let failover = if !is_primary && has_other {
+                    true
+                } else {
+                    match &se.err {
+                        CoreError::RemoteFileChanged(_)
+                        | CoreError::TooManyRedirects(_)
+                        | CoreError::Timeout
+                        | CoreError::Network(_)
+                        | CoreError::RangeNotSupported(_) => true,
+                        CoreError::HttpStatus(s) => {
+                            *s >= 500 || *s == 404 || *s == 410 || *s == 429
+                        }
+                        _ => false,
+                    }
                 };
-                if !rejectable {
-                    return Err((err, start_offset, retry_after));
+                if !failover || !has_other {
+                    // Preserve a retryable primary error over a fatal secondary-mirror error.
+                    if !is_primary && let Some(p_err) = primary_retryable_err {
+                        return Err(p_err);
+                    }
+                    return Err(se);
+                }
+                if !is_race || !is_primary {
+                    pool.record_failure(mirror_idx);
                 }
-                pool.record_failure(mirror_idx);
                 tracing::debug!(
                     seg = wa.seg_index,
                     mirror = mirror_idx,
-                    "mirror rejected, failing over: {err}"
+                    "mirror rejected, failing over: {}",
+                    se.err
                 );
                 avoid = Some(mirror_idx);
-                last_err = Some((err, start_offset, retry_after));
+                last_err = Some(se);
             }
         }
     }
-    Err(last_err.unwrap_or((
-        CoreError::Internal("mirror pool exhausted without error".to_owned()),
-        start_offset,
-        None,
-    )))
+
+    Err(primary_retryable_err.or(last_err).unwrap_or_else(|| {
+        StreamErr::plain(
+            CoreError::Internal("mirror pool exhausted without error".to_owned()),
+            start_offset,
+            None,
+        )
+    }))
+}
+
+fn build_range_headers(
+    use_range: bool,
+    start_offset: u64,
+    initial_end: Option<u64>,
+) -> Result<Option<HeaderMap>, StreamErr> {
+    let mut extra = HeaderMap::new();
+    if use_range {
+        let range_val = match initial_end {
+            Some(end) => {
+                if end <= start_offset {
+                    return Ok(None);
+                }
+                format!("bytes={}-{}", start_offset, end - 1)
+            }
+            None => format!("bytes={start_offset}-"),
+        };
+        let hv = HeaderValue::from_str(&range_val).map_err(|e| {
+            StreamErr::plain(CoreError::Internal(e.to_string()), start_offset, None)
+        })?;
+        extra.insert(RANGE, hv);
+    }
+    Ok(Some(extra))
 }
 
-/// Sends one request to one URL and validates the segment contract.
 #[allow(clippy::too_many_arguments)]
 async fn request_one(
     client: &HttpClient,
@@ -386,21 +571,18 @@ async fn request_one(
     force_h1: bool,
     connect_cap: Duration,
     start_offset: u64,
+    mirror_idx: Option<usize>,
 ) -> Result<reqwest::Response, StreamErr> {
     let req_fut =
         client.send_following_redirects_for(force_h1, Method::GET, url, base_headers, extra);
 
     let redirected = tokio::select! {
-        res = tokio::time::timeout(connect_cap, req_fut) => {
-            match res {
-                Ok(Ok(r)) => r,
-                Ok(Err(e)) => return Err((e, start_offset, None)),
-                Err(_) => return Err((CoreError::Timeout, start_offset, None)),
-            }
-        }
-        _ = cancel.changed() => {
-            return Err((CoreError::Cancelled, start_offset, None));
-        }
+        res = tokio::time::timeout(connect_cap, req_fut) => match res {
+            Ok(Ok(r)) => r,
+            Ok(Err(e)) => return Err(StreamErr::plain(e, start_offset, mirror_idx)),
+            Err(_) => return Err(StreamErr::plain(CoreError::Timeout, start_offset, mirror_idx)),
+        },
+        _ = cancel.changed() => return Err(StreamErr::plain(CoreError::Cancelled, start_offset, None)),
     };
 
     let resp = redirected.response;
@@ -408,13 +590,13 @@ async fn request_one(
     let retry_after = parse_retry_after(resp.headers());
 
     if let Some(reason) = check_needs_browser_auth(status, resp.headers(), filename) {
-        return Err((
+        return Err(StreamErr::plain(
             CoreError::NeedsBrowserAuth {
                 status: Some(status.as_u16()),
                 reason,
             },
             start_offset,
-            None,
+            mirror_idx,
         ));
     }
 
@@ -425,203 +607,292 @@ async fn request_one(
         extra.contains_key(&RANGE),
         start_offset,
         retry_after,
+        mirror_idx,
     )?;
 
     Ok(resp)
 }
 
-/// Enforces the `206` + `Content-Range` + total-size contract for ranged
-/// requests, and plain success for full-body requests.
 fn validate_segment_response(
     expected_total: Option<u64>,
     status: StatusCode,
     headers: &HeaderMap,
     use_range: bool,
     start_offset: u64,
-    retry_after: Option<std::time::Duration>,
+    retry_after: Option<Duration>,
+    mirror_idx: Option<usize>,
 ) -> Result<(), StreamErr> {
+    let mk = |err: CoreError, ra: Option<Duration>| StreamErr {
+        err,
+        progressed_to: start_offset,
+        retry_after: ra,
+        mirror_idx,
+        took_over: false,
+    };
+
     if use_range {
-        // P0: a 200 in answer to a Range request means the server ignored the
-        // range — with or without `If-Range`. Streaming its body at our current
-        // offset would corrupt the file, so reject it unconditionally.
         if status == StatusCode::OK {
-            return Err((
+            return Err(mk(
                 CoreError::RemoteFileChanged("server returned 200 OK instead of 206".to_owned()),
-                start_offset,
                 None,
             ));
         }
         if status == StatusCode::RANGE_NOT_SATISFIABLE {
-            return Err((
+            return Err(mk(
                 CoreError::RemoteFileChanged("HTTP 416 Range Not Satisfiable".to_owned()),
-                start_offset,
                 None,
             ));
         }
         if status != StatusCode::PARTIAL_CONTENT {
-            return Err((
-                CoreError::HttpStatus(status.as_u16()),
-                start_offset,
-                retry_after,
-            ));
+            return Err(mk(CoreError::HttpStatus(status.as_u16()), retry_after));
         }
         let cr_raw = headers
             .get(CONTENT_RANGE)
             .and_then(|v| v.to_str().ok())
             .ok_or_else(|| {
-                (
+                mk(
                     CoreError::RangeNotSupported("missing Content-Range header".to_owned()),
-                    start_offset,
                     None,
                 )
             })?;
         let cr = parse_content_range(cr_raw).ok_or_else(|| {
-            (
+            mk(
                 CoreError::RangeNotSupported(format!("invalid Content-Range: {cr_raw}")),
-                start_offset,
                 None,
             )
         })?;
         if cr.start != start_offset {
-            return Err((
+            return Err(mk(
                 CoreError::RangeNotSupported(format!(
                     "expected Content-Range start {start_offset}, got {}",
                     cr.start
                 )),
-                start_offset,
                 None,
             ));
         }
         if let (Some(expected), Some(actual)) = (expected_total, cr.total)
             && expected != actual
         {
-            return Err((
+            return Err(mk(
                 CoreError::RemoteFileChanged(format!(
                     "remote total changed from {expected} to {actual}"
                 )),
-                start_offset,
                 None,
             ));
         }
     } else if !status.is_success() {
-        return Err((
-            CoreError::HttpStatus(status.as_u16()),
-            start_offset,
-            retry_after,
-        ));
+        return Err(mk(CoreError::HttpStatus(status.as_u16()), retry_after));
     }
     Ok(())
 }
 
-/// Pumps the validated response body into the disk writer with RAM permits,
-/// limiter pacing, claim-checked positional writes, and worker speed tracking.
 async fn pump_segment_body(
     ctx: &mut WorkerContext,
     wa: &WorkAssignment,
-    mut resp: reqwest::Response,
+    mut opened: OpenedSegment,
     start_offset: u64,
-) -> Result<u64, StreamErr> {
-    let mut cur = start_offset;
+    end_now: Option<u64>,
+    is_race: bool,
+) -> Result<(), StreamErr> {
+    let init_target = compute_batch_target(ctx, is_race);
+    let mut st = BodyState {
+        cur: start_offset,
+        is_racing: is_race,
+        took_over: false,
+        received_any: false,
+        target: init_target,
+        acc: BytesMut::with_capacity(init_target.max(MIN_BATCH_BYTES)),
+        mirror_idx: opened.mirror_idx,
+    };
+
     loop {
         if *ctx.cancel.borrow() {
-            return Err((CoreError::Cancelled, cur, None));
+            return Err(body_err(CoreError::Cancelled, &st, None));
         }
-
         let chunk_res = tokio::select! {
-            res = tokio::time::timeout(ctx.config.read_stall_timeout, resp.chunk()) => res,
-            _ = ctx.cancel.changed() => return Err((CoreError::Cancelled, cur, None)),
+            res = tokio::time::timeout(ctx.config.read_stall_timeout, opened.resp.chunk()) => res,
+            _ = ctx.cancel.changed() => return Err(body_err(CoreError::Cancelled, &st, None)),
         };
 
         let chunk_opt = match chunk_res {
             Ok(Ok(opt)) => opt,
-            Ok(Err(e)) => return Err((map_reqwest_err(&e), cur, None)),
+            Ok(Err(e)) => {
+                if !st.acc.is_empty()
+                    && let Err(fe) = flush_acc(ctx, wa, &mut st).await
+                    && matches!(fe.err, CoreError::Internal(_))
+                {
+                    return Err(fe);
+                }
+                return Err(body_err(map_reqwest_err(&e), &st, st.mirror_idx));
+            }
             Err(_) => {
                 ctx.metrics.add_stall();
-                return Err((CoreError::Timeout, cur, None));
+                if !st.acc.is_empty()
+                    && let Err(fe) = flush_acc(ctx, wa, &mut st).await
+                    && matches!(fe.err, CoreError::Internal(_))
+                {
+                    return Err(fe);
+                }
+                return Err(body_err(CoreError::Timeout, &st, st.mirror_idx));
             }
         };
 
-        let Some(mut bytes) = chunk_opt else {
-            return Ok(cur);
+        let Some(bytes) = chunk_opt else {
+            if !st.acc.is_empty() && matches!(flush_acc(ctx, wa, &mut st).await?, FlushStatus::Stop)
+            {
+                return Ok(());
+            }
+            // Guard against servers returning 206 with an empty body (would spin forever).
+            if !st.received_any && ctx.supports_ranges && end_now.is_some_and(|e| start_offset < e)
+            {
+                let msg = if opened.is_primary_origin {
+                    "premature EOF: server returned 0 bytes for non-empty range"
+                } else {
+                    "mirror returned empty range body"
+                };
+                return Err(body_err(
+                    CoreError::Network(msg.to_owned()),
+                    &st,
+                    st.mirror_idx,
+                ));
+            }
+            return Ok(());
         };
+
         if bytes.is_empty() {
             continue;
         }
+        st.received_any = true;
+        st.acc.extend_from_slice(&bytes);
+        st.target = compute_batch_target(ctx, st.is_racing);
 
-        // Split oversized network chunks so RAM permits remain fine-grained.
-        while !bytes.is_empty() {
-            if *ctx.cancel.borrow() {
-                return Err((CoreError::Cancelled, cur, None));
-            }
-            let take = bytes.len().min(ctx.config.worker_chunk_cap_bytes);
-            let piece = bytes.split_to(take);
-
-            // Authorize exact write slice under planner mutex BEFORE sending.
-            let disposition = {
-                let mut planner = ctx.planner.lock().map_err(|_| {
-                    (
-                        CoreError::Internal("planner mutex poisoned".to_owned()),
-                        cur,
-                        None,
-                    )
-                })?;
-                planner.claim_write_at(wa.seg_index, wa.worker_uid, cur, piece.len())
-            };
+        let hit_end = end_now.is_some_and(|e| st.cur.saturating_add(st.acc.len() as u64) >= e);
+        if (st.acc.len() >= st.target || hit_end)
+            && matches!(flush_acc(ctx, wa, &mut st).await?, FlushStatus::Stop)
+        {
+            return Ok(());
+        }
+    }
+}
 
-            let (write_offset, skip_front, accepted_len, reached_end) = match disposition {
-                WriteDisposition::Write {
-                    offset,
-                    skip_front,
-                    accepted_len,
-                    reached_end,
-                } => (offset, skip_front, accepted_len, reached_end),
-                // Chunk already claimed by the rival owner within catch-up
-                // window: drop the bytes and keep reading.
-                WriteDisposition::Discard { new_cursor } => {
-                    cur = new_cursor;
-                    continue;
-                }
-                // Lost the race or the segment finished: drop this slower
-                // socket cleanly and let the planner reassign work.
-                WriteDisposition::Preempted | WriteDisposition::Done => {
-                    return Ok(cur);
+async fn flush_acc(
+    ctx: &mut WorkerContext,
+    wa: &WorkAssignment,
+    st: &mut BodyState,
+) -> Result<FlushStatus, StreamErr> {
+    let cap = st.target.max(MIN_BATCH_BYTES);
+    let mut batch = std::mem::replace(&mut st.acc, BytesMut::with_capacity(cap)).freeze();
+
+    while !batch.is_empty() {
+        let take = batch.len().min(ctx.config.worker_chunk_cap_bytes);
+        let piece = batch.split_to(take);
+        let disposition = ctx
+            .planner
+            .lock()
+            .map_err(|_| {
+                body_err(
+                    CoreError::Internal("planner mutex poisoned".to_owned()),
+                    st,
+                    None,
+                )
+            })?
+            .claim_write_at(wa.seg_index, wa.worker_uid, st.cur, piece.len());
+
+        match disposition {
+            WriteDisposition::Write {
+                offset,
+                skip_front,
+                accepted_len,
+                reached_end,
+            } => {
+                if st.is_racing {
+                    st.is_racing = false;
+                    st.took_over = true;
                 }
-            };
-
-            let send_bytes = piece.slice(skip_front..skip_front + accepted_len);
-            let len = send_bytes.len();
-
-            ctx.global_limiter.acquire(len, &mut ctx.cancel).await;
-            ctx.job_limiter.acquire(len, &mut ctx.cancel).await;
+                let data = piece.slice(skip_front..skip_front + accepted_len);
+                let len = data.len();
+
+                ctx.global_limiter.acquire(len, &mut ctx.cancel).await;
+                ctx.job_limiter.acquire(len, &mut ctx.cancel).await;
+                let Some(lease) =
+                    BufferBudget::acquire_pair(&ctx.global_budget, &ctx.job_budget, len).await
+                else {
+                    return Err(body_err(CoreError::Cancelled, st, None));
+                };
 
-            let Some(lease) =
-                BufferBudget::acquire_pair(&ctx.global_budget, &ctx.job_budget, len).await
-            else {
-                return Err((CoreError::Cancelled, cur, None));
-            };
+                let msg = WriterMsg::Write {
+                    seg_index: wa.seg_index,
+                    seg_start: wa.start_byte,
+                    offset,
+                    data,
+                    _lease: lease,
+                };
+                if ctx.writer_tx.send(msg).await.is_err() {
+                    return Err(body_err(
+                        CoreError::Internal("disk writer exited unexpectedly".to_owned()),
+                        st,
+                        None,
+                    ));
+                }
 
-            let msg = WriterMsg::Write {
-                seg_index: wa.seg_index,
-                seg_start: wa.start_byte,
-                offset: write_offset,
-                data: send_bytes,
-                _lease: lease,
-            };
-            if ctx.writer_tx.send(msg).await.is_err() {
-                return Err((
-                    CoreError::Internal("disk writer exited unexpectedly".to_owned()),
-                    cur,
-                    None,
-                ));
+                ctx.metrics.add_bytes(len as u64);
+                ctx.worker_speed.record(len as u64);
+                if let Some(m_idx) = st.mirror_idx
+                    && let Some(pool) = &ctx.mirrors
+                    && ctx.worker_speed.ewma_bps > 0.0
+                {
+                    pool.record_speed(m_idx, ctx.worker_speed.ewma_bps);
+                }
+                st.cur = offset.saturating_add(len as u64);
+                if reached_end {
+                    return Ok(FlushStatus::Stop);
+                }
             }
-
-            ctx.metrics.add_bytes(len as u64);
-            ctx.worker_speed.record(len as u64);
-            cur = write_offset.saturating_add(len as u64);
-
-            if reached_end {
-                return Ok(cur);
+            WriteDisposition::Discard { new_cursor } => {
+                st.cur = new_cursor;
+            }
+            WriteDisposition::Preempted | WriteDisposition::Done => {
+                return Ok(FlushStatus::Stop);
             }
         }
     }
+    Ok(FlushStatus::Continue)
+}
+
+fn compute_batch_target(ctx: &WorkerContext, is_racing: bool) -> usize {
+    if is_racing {
+        return 1; // Claim immediately on first chunk while racing a slow tail.
+    }
+    let per_worker = ctx
+        .job_budget
+        .max_chunk_bytes()
+        .checked_div(usize::from(ctx.max_connections.max(1)))
+        .unwrap_or(ctx.config.worker_chunk_cap_bytes);
+    let mut target = ctx
+        .config
+        .worker_chunk_cap_bytes
+        .min(per_worker)
+        .max(MIN_BATCH_BYTES);
+    if let Some(rate) = ctx.job_limiter.rate().or_else(|| ctx.global_limiter.rate()) {
+        let tenth = usize::try_from((rate / 10).max(MIN_BATCH_BYTES as u64)).unwrap_or(target);
+        target = target.min(tenth);
+    }
+    target
+}
+
+fn body_err(err: CoreError, st: &BodyState, mirror_idx: Option<usize>) -> StreamErr {
+    StreamErr {
+        err,
+        progressed_to: st.cur,
+        retry_after: None,
+        mirror_idx,
+        took_over: st.took_over,
+    }
+}
+
+/// Compares origins without calling `Url::origin()` (avoids RUSTSEC-2026-0592).
+fn same_origin_safe(a: &Url, b: &Url) -> bool {
+    a.scheme() == b.scheme()
+        && a.host_str() == b.host_str()
+        && a.port_or_known_default() == b.port_or_known_default()
 }
diff --git a/crates/dlm-daemon/src/app.rs b/crates/dlm-daemon/src/app.rs
index 630799d..c41d702 100644
--- a/crates/dlm-daemon/src/app.rs
+++ b/crates/dlm-daemon/src/app.rs
@@ -25,6 +25,7 @@ use dlm_storage::segments_repo::CheckpointMeta;
 use dlm_storage::{JobFilter, NewJobRow, StorageError};
 use std::collections::{HashMap, HashSet};
 use std::path::{Path, PathBuf};
+use std::sync::atomic::{AtomicU64, Ordering};
 use std::sync::{Arc, Mutex};
 use std::time::{Duration, SystemTime, UNIX_EPOCH};
 use tokio::sync::{RwLock, mpsc, watch};
@@ -32,7 +33,8 @@ use tokio::task::JoinHandle;
 use url::Url;
 
 const SUBSCRIBER_QUEUE_CAP: usize = 64;
-const PROGRESS_TICK_MS: u64 = 200; // 5 Hz — silky smooth without burning UI/CPU.
+const PROGRESS_TICK_MS: u64 = 200; // 5 Hz — smooth without burning UI/CPU.
+const MAX_MIRRORS: usize = 16;
 
 #[derive(Debug)]
 struct ActiveJob {
@@ -68,8 +70,7 @@ pub struct DaemonApp {
     pub db: AsyncDb,
     pub settings: RwLock<AppSettings>,
     pub engine_config: RwLock<EngineConfig>,
-    /// Hot-swappable client: rebuilt immediately when `settings.proxy` changes
-    /// (Wave 1) so proxy edits apply without restarting the daemon.
+    /// Hot-swappable client: rebuilt only after proxy validation succeeds.
     pub http_client: RwLock<HttpClient>,
     pub host_policy: HostPolicyRegistry,
     pub global_budget: BufferBudget,
@@ -77,8 +78,11 @@ pub struct DaemonApp {
     pub disk_cache: DiskSpaceCache,
     pub sleep_inhibitor: SleepInhibitor,
     active: Mutex<HashMap<JobId, ActiveJob>>,
+    /// Incremented on every `pause_all()` so in-flight `spawn_job_task` / `add_media_job`
+    /// calls started beforehand abort instead of racing past `pause_all()`.
+    pause_epoch: AtomicU64,
     subscribers: Mutex<HashMap<u64, Subscriber>>,
-    next_sub_id: std::sync::atomic::AtomicU64,
+    next_sub_id: AtomicU64,
     bg_tx: mpsc::Sender<BgWork>,
     pub shutdown_tx: watch::Sender<bool>,
 }
@@ -163,8 +167,9 @@ impl DaemonApp {
             disk_cache: DiskSpaceCache::new(Duration::from_secs(5)),
             sleep_inhibitor: SleepInhibitor::spawn(),
             active: Mutex::new(HashMap::new()),
+            pause_epoch: AtomicU64::new(0),
             subscribers: Mutex::new(HashMap::new()),
-            next_sub_id: std::sync::atomic::AtomicU64::new(1),
+            next_sub_id: AtomicU64::new(1),
             bg_tx,
             shutdown_tx,
         });
@@ -173,8 +178,6 @@ impl DaemonApp {
         spawn_progress_broadcaster(Arc::clone(&app));
         spawn_host_cap_persister(Arc::clone(&app));
 
-        // Preload persisted per-host connection caps so a daemon restart does not
-        // forget 429/503 backoff that is still inside its cooldown window.
         if let Ok(rules) = app.db.call(|s| s.list_host_rules()).await {
             for rule in rules {
                 app.host_policy
@@ -186,9 +189,7 @@ impl DaemonApp {
     }
 
     pub fn register_subscriber(&self, tx: mpsc::Sender<ServerMessage>) -> u64 {
-        let id = self
-            .next_sub_id
-            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
+        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
         if let Ok(mut map) = self.subscribers.lock() {
             map.insert(id, Subscriber { tx });
         }
@@ -398,16 +399,16 @@ impl DaemonApp {
             }
             Request::SetGlobalSpeedLimit { bytes_per_sec } => {
                 let clean = bytes_per_sec.filter(|&v| v > 0);
-                self.global_limiter.set_rate(clean);
-                let mut settings = self.settings.write().await;
-                settings.global_speed_limit_bps = clean;
-                let save_copy = settings.clone();
-                drop(settings);
+                let mut save_copy = self.settings.read().await.clone();
+                save_copy.global_speed_limit_bps = clean;
+                let save_db = save_copy.clone();
                 let now = now_unix();
                 self.db
-                    .call(move |s| s.save_settings(&save_copy, now))
+                    .call(move |s| s.save_settings(&save_db, now))
                     .await
                     .map_err(|e| storage_err(&e))?;
+                self.global_limiter.set_rate(clean);
+                *self.settings.write().await = save_copy;
                 Ok(Response::Ok)
             }
             Request::SetJobSpeedLimit {
@@ -415,11 +416,6 @@ impl DaemonApp {
                 bytes_per_sec,
             } => {
                 let clean = bytes_per_sec.filter(|&v| v > 0);
-                if let Ok(map) = self.active.lock()
-                    && let Some(aj) = map.get(&job_id)
-                {
-                    aj.limiter.set_rate(clean);
-                }
                 let now = now_unix();
                 self.db
                     .call(move |s| {
@@ -431,6 +427,11 @@ impl DaemonApp {
                     })
                     .await
                     .map_err(|e| storage_err(&e))?;
+                if let Ok(map) = self.active.lock()
+                    && let Some(aj) = map.get(&job_id)
+                {
+                    aj.limiter.set_rate(clean);
+                }
                 Ok(Response::Ok)
             }
             Request::StartQueue { queue_id } => {
@@ -453,38 +454,44 @@ impl DaemonApp {
             }),
             Request::UpdateSettings { mut settings } => {
                 settings.sanitize();
-                self.global_limiter
-                    .set_rate(settings.global_speed_limit_bps);
-                // Wave 1: rebuild the HTTP client immediately when the proxy
-                // settings changed so edits apply without a daemon restart.
-                // Credentials are never logged — only the build result is.
-                let proxy_changed = self.settings.read().await.proxy != settings.proxy;
-                {
-                    let mut ec = self.engine_config.write().await;
-                    ec.force_http1_for_segments = settings.force_http1_for_segments;
-                    ec.proxy = settings.proxy.clone();
-                }
-                if proxy_changed {
-                    let ec = self.engine_config.read().await.clone();
-                    match HttpClient::new(&ec) {
-                        Ok(client) => {
-                            *self.http_client.write().await = client;
-                        }
-                        Err(e) => {
-                            return Err(ProtocolError::new(
-                                ErrorCode::InvalidRequest,
-                                format!("invalid proxy settings: {e}"),
-                            ));
-                        }
-                    }
-                }
+
+                // Build and validate everything into staging copies FIRST so a bad proxy
+                // or DB error leaves live state completely untouched (atomic commit).
+                let mut next_ec = self.engine_config.read().await.clone();
+                next_ec.force_http1_for_segments = settings.force_http1_for_segments;
+                next_ec.default_user_agent = settings.user_agent.clone();
+                let client_changed = {
+                    let cur = self.settings.read().await;
+                    cur.proxy != settings.proxy || cur.user_agent != settings.user_agent
+                };
+                next_ec.proxy = settings.proxy.clone();
+
+                let new_client = if client_changed {
+                    Some(HttpClient::new(&next_ec).map_err(|e| {
+                        ProtocolError::new(
+                            ErrorCode::InvalidRequest,
+                            format!("invalid proxy or HTTP settings: {e}"),
+                        )
+                    })?)
+                } else {
+                    None
+                };
+
                 let save_copy = settings.clone();
-                *self.settings.write().await = settings;
                 let now = now_unix();
                 self.db
                     .call(move |s| s.save_settings(&save_copy, now))
                     .await
                     .map_err(|e| storage_err(&e))?;
+
+                if let Some(client) = new_client {
+                    *self.http_client.write().await = client;
+                }
+                *self.engine_config.write().await = next_ec;
+                self.global_limiter
+                    .set_rate(settings.global_speed_limit_bps);
+                *self.settings.write().await = settings;
+
                 self.pump_scheduler().await;
                 Ok(Response::Ok)
             }
@@ -713,24 +720,11 @@ impl DaemonApp {
             .filter(|s| !s.trim().is_empty())
             .unwrap_or(settings.default_save_dir);
         let save_dir = PathBuf::from(&save_dir_str);
-        std::fs::create_dir_all(&save_dir)
-            .map_err(|e| ProtocolError::new(ErrorCode::DiskIo, e.to_string()))?;
-
-        let existing_names: HashSet<String> = self
-            .db
-            .call(|s| {
-                let (rows, _) = s.list_jobs(&JobFilter {
-                    limit: 5000,
-                    ..JobFilter::default()
-                })?;
-                Ok(rows
-                    .into_iter()
-                    .map(|r| r.summary.filename.to_ascii_lowercase())
-                    .collect())
-            })
+        tokio::fs::create_dir_all(&save_dir)
             .await
-            .map_err(|e| storage_err(&e))?;
+            .map_err(|e| ProtocolError::new(ErrorCode::DiskIo, e.to_string()))?;
 
+        let existing_names = load_reserved_filenames(&self.db, &save_dir_str).await?;
         let (filename, _final_path, part_path) =
             unique_destination(&save_dir, &safe_name, &existing_names);
 
@@ -795,10 +789,9 @@ impl DaemonApp {
         Ok(stored.summary)
     }
 
-    /// Registers a browser-media job (yt-dlp / HLS / DASH) that runs OUTSIDE the
-    /// segmented queue pump: state is stored as `downloading` immediately and an
-    /// `ActiveJob` handle is registered so `PauseJob` / `PauseAll` cancel it cleanly.
-    #[allow(clippy::too_many_lines)]
+    /// Registers a browser-media job (`yt-dlp` / HLS / DASH) that runs outside the
+    /// segmented queue pump, honoring disk reserve, `pause_epoch`, and sleep inhibition.
+    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
     async fn add_media_job(
         self: &Arc<Self>,
         url: String,
@@ -810,43 +803,46 @@ impl DaemonApp {
         headers: Vec<HeaderEntry>,
     ) -> Result<JobSummary, ProtocolError> {
         let parsed = HttpClient::validate_url(&url).map_err(|e| e.to_protocol_error())?;
+        let epoch_at_entry = self.pause_epoch.load(Ordering::Acquire);
         let settings = self.settings.read().await.clone();
 
+        let user_supplied_name = filename.as_deref().is_some_and(|s| !s.trim().is_empty());
         let raw_name = filename
-            .clone()
             .filter(|s| !s.trim().is_empty())
             .or_else(|| dlm_core::filename::filename_from_url(&parsed))
             .unwrap_or_else(|| "media".to_owned());
         let safe_name = sanitize_filename(&raw_name);
 
         let save_dir_str = save_dir
-            .clone()
             .filter(|s| !s.trim().is_empty())
             .unwrap_or_else(|| settings.default_save_dir.clone());
-        let save_dir = PathBuf::from(&save_dir_str);
-        std::fs::create_dir_all(&save_dir)
+        let save_dir_path = PathBuf::from(&save_dir_str);
+        tokio::fs::create_dir_all(&save_dir_path)
+            .await
             .map_err(|e| ProtocolError::new(ErrorCode::DiskIo, e.to_string()))?;
 
-        let existing_names: HashSet<String> = self
-            .db
-            .call(|s| {
-                let (rows, _) = s.list_jobs(&JobFilter {
-                    limit: 5000,
-                    ..JobFilter::default()
-                })?;
-                Ok(rows
-                    .into_iter()
-                    .map(|r| r.summary.filename.to_ascii_lowercase())
-                    .collect())
-            })
-            .await
-            .map_err(|e| storage_err(&e))?;
+        if let Some(avail) = self.disk_cache.remaining_bytes(&save_dir_path)
+            && avail < settings.min_free_disk_bytes
+        {
+            return Err(ProtocolError::new(
+                ErrorCode::InsufficientDiskSpace,
+                format!(
+                    "free disk {avail} bytes is below reserve {} bytes",
+                    settings.min_free_disk_bytes
+                ),
+            ));
+        }
 
+        let existing_names = load_reserved_filenames(&self.db, &save_dir_str).await?;
         let (fname, final_path, part_path) =
-            unique_destination(&save_dir, &safe_name, &existing_names);
+            unique_destination(&save_dir_path, &safe_name, &existing_names);
 
         let id = JobId::new();
         let now = now_unix();
+        // Security: always pass the sanitized, collision-free basename to `yt-dlp -o`,
+        // NEVER the raw caller-supplied `filename` (prevents `../../` escape).
+        let fixed_name = user_supplied_name.then(|| fname.clone());
+
         let row = NewJobRow {
             id,
             url: url.clone(),
@@ -855,8 +851,6 @@ impl DaemonApp {
             part_path: part_path.to_string_lossy().into_owned(),
             category_id: None,
             queue_id: None,
-            // Media jobs bypass the segmented queue pump on purpose:
-            // `downloading` is an active state the crash-recovery path can revert.
             state: JobState::Downloading,
             max_connections: 1,
             speed_limit_bps: None,
@@ -883,6 +877,21 @@ impl DaemonApp {
             .map_err(|e| storage_err(&e))?
             .ok_or_else(|| ProtocolError::new(ErrorCode::Internal, "inserted job missing"))?;
 
+        // Check if `pause_all()` or shutdown fired while creating the job row.
+        if *self.shutdown_tx.borrow() || self.pause_epoch.load(Ordering::Acquire) != epoch_at_entry
+        {
+            let _ = self
+                .db
+                .call(move |s| s.update_job_state(id, JobState::Paused, None, None, false, now))
+                .await;
+            let mut summary = stored.summary;
+            summary.state = JobState::Paused;
+            self.broadcast_event(Event::JobAdded {
+                job: summary.clone(),
+            });
+            return Ok(summary);
+        }
+
         self.broadcast_event(Event::JobAdded {
             job: stored.summary.clone(),
         });
@@ -893,59 +902,102 @@ impl DaemonApp {
 
         let app = Arc::clone(self);
         let client = self.http_client.read().await.clone();
-        let out_dir = save_dir.clone();
-        let fixed_name = filename.clone().filter(|s| !s.trim().is_empty());
-        let fmt = format_selector.clone();
         let tick = Arc::clone(&latest_tick);
-        let headers_ref = headers.clone();
-        let referer_ref = referer.clone();
-        let ua_ref = user_agent.clone();
-        let part = part_path.clone();
-        let final_p = final_path.clone();
-
-        let join = tokio::spawn(async move {
-            let outcome = run_media_download(
-                &app,
-                &client,
-                &url,
-                &fmt,
-                fixed_name.as_deref(),
-                &out_dir,
-                &part,
-                &final_p,
-                referer_ref.as_deref(),
-                ua_ref.as_deref(),
-                &headers_ref,
-                &mut cancel_rx,
-                &tick,
-            )
-            .await;
-            app.finish_media_job(id, outcome).await;
-        });
-
-        if let Ok(mut map) = self.active.lock() {
-            map.insert(
-                id,
-                ActiveJob {
-                    cancel_tx,
-                    limiter,
-                    latest_tick,
-                    join,
-                },
-            );
+        let out_dir = save_dir_path;
+        let part = part_path;
+        let final_p = final_path;
+
+        let aborted = {
+            let Ok(mut map) = self.active.lock() else {
+                return Err(ProtocolError::new(
+                    ErrorCode::Internal,
+                    "active job map mutex poisoned",
+                ));
+            };
+            if *self.shutdown_tx.borrow()
+                || self.pause_epoch.load(Ordering::Acquire) != epoch_at_entry
+            {
+                true
+            } else {
+                let was_empty = map.is_empty();
+                let join = tokio::spawn(async move {
+                    let outcome = run_media_download(
+                        &app,
+                        &client,
+                        &url,
+                        &format_selector,
+                        fixed_name.as_deref(),
+                        &out_dir,
+                        &part,
+                        &final_p,
+                        referer.as_deref(),
+                        user_agent.as_deref(),
+                        &headers,
+                        &mut cancel_rx,
+                        &tick,
+                    )
+                    .await;
+                    app.finish_media_job(id, outcome).await;
+                });
+                map.insert(
+                    id,
+                    ActiveJob {
+                        cancel_tx,
+                        limiter,
+                        latest_tick,
+                        join,
+                    },
+                );
+                // Sleep inhibition strictly serializes with the active map.
+                if was_empty {
+                    self.sleep_inhibitor.acquire();
+                }
+                false
+            }
+        };
+        if aborted {
+            let _ = self
+                .db
+                .call(move |s| s.update_job_state(id, JobState::Paused, None, None, false, now))
+                .await;
+            let mut summary = stored.summary;
+            summary.state = JobState::Paused;
+            self.broadcast_event(Event::JobUpdated {
+                job: summary.clone(),
+            });
+            return Ok(summary);
         }
         Ok(stored.summary)
     }
 
-    /// Persists the final state of a media job when its runner task exits.
+    #[allow(clippy::too_many_lines)]
     async fn finish_media_job(
         self: &Arc<Self>,
         job_id: JobId,
         outcome: Result<u64, dlm_protocols::ProtocolAdapterError>,
     ) {
-        if let Ok(mut map) = self.active.lock() {
-            map.remove(&job_id);
-        }
+        let last_tick_bytes = match self.active.lock() {
+            Ok(mut map) => {
+                let bytes = map
+                    .remove(&job_id)
+                    .and_then(|aj| {
+                        aj.latest_tick
+                            .lock()
+                            .ok()
+                            .and_then(|g| g.as_ref().map(|t| t.downloaded_bytes))
+                    })
+                    .unwrap_or(0);
+                // Sleep inhibition serializes with the active map: release while
+                // still holding the lock so a concurrent `acquire()` can never
+                // race past a later `map.is_empty()` re-check and leak inhibition.
+                if map.is_empty() {
+                    self.sleep_inhibitor.release();
+                }
+                bytes
+            }
+            Err(_) => 0,
+        };
+
         let now = now_unix();
         let keep_secrets = self.settings.read().await.keep_secrets_after_completion;
         let stored = self
@@ -957,6 +1009,8 @@ impl DaemonApp {
 
         match outcome {
             Ok(bytes) => {
+                // `yt-dlp` returns 0 when exact output size is unavailable; keep last reported bytes.
+                let recorded_bytes = if bytes > 0 { bytes } else { last_tick_bytes };
                 let final_url = stored
                     .as_ref()
                     .and_then(|row| {
@@ -969,7 +1023,14 @@ impl DaemonApp {
                 let _ = self
                     .db
                     .call(move |s| {
-                        s.mark_job_completed(job_id, &final_url, bytes, None, !keep_secrets, now)
+                        s.mark_job_completed(
+                            job_id,
+                            &final_url,
+                            recorded_bytes,
+                            None,
+                            !keep_secrets,
+                            now,
+                        )
                     })
                     .await;
             }
@@ -1041,14 +1102,23 @@ impl DaemonApp {
 
         self.emit_job_updated(job_id).await;
         self.pump_scheduler().await;
+
+        if self.active.lock().is_ok_and(|m| m.is_empty()) {
+            trim_idle_memory();
+        }
     }
 
     async fn pause_job(self: &Arc<Self>, job_id: JobId) -> Result<(), ProtocolError> {
         let cancel_and_join = self.active.lock().ok().and_then(|mut map| {
-            map.remove(&job_id).map(|aj| {
+            let join = map.remove(&job_id).map(|aj| {
                 let _ = aj.cancel_tx.send(true);
                 aj.join
-            })
+            });
+            // Sleep inhibition serializes with the active map.
+            if map.is_empty() {
+                self.sleep_inhibitor.release();
+            }
+            join
         });
         if let Some(join) = cancel_and_join {
             let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
@@ -1065,9 +1135,9 @@ impl DaemonApp {
     }
 
     pub async fn pause_all(self: &Arc<Self>) -> Result<(), ProtocolError> {
-        // P0: flip queued rows to `paused` BEFORE cancelling active handles,
-        // otherwise pump_scheduler() may (re)start queued jobs while we wait
-        // on the join handles below.
+        // Bump epoch FIRST so any in-flight `spawn_job_task` / `add_media_job` sees it and aborts.
+        self.pause_epoch.fetch_add(1, Ordering::Release);
+
         let now = now_unix();
         let _ = self
             .db
@@ -1084,9 +1154,14 @@ impl DaemonApp {
             .active
             .lock()
             .map(|mut m| {
-                m.drain()
+                let handles: Vec<(JobId, watch::Sender<bool>, JoinHandle<()>)> = m
+                    .drain()
                     .map(|(id, aj)| (id, aj.cancel_tx, aj.join))
-                    .collect()
+                    .collect();
+                // The drained map is empty by construction: release under the lock
+                // so inhibition state serializes with the active map.
+                self.sleep_inhibitor.release();
+                handles
             })
             .unwrap_or_default();
 
@@ -1100,16 +1175,8 @@ impl DaemonApp {
         Ok(())
     }
 
-    /// Pauses every job of one queue (queued rows + active handles). Used by
-    /// the scheduler when a queue's scheduled window exits so nothing keeps
-    /// running (or starts) outside the window.
+    /// Pauses every job of one queue concurrently and calls `pump_scheduler()` once afterward.
     pub async fn pause_queue_jobs(self: &Arc<Self>, queue_id: &str) {
-        let qid_owned = queue_id.to_owned();
-        let inflight = self
-            .db
-            .call(move |s| s.inflight_job_ids_for_queue(&qid_owned))
-            .await
-            .unwrap_or_default();
         let now = now_unix();
         let qid_owned2 = queue_id.to_owned();
         let paused_rows = self
@@ -1121,17 +1188,46 @@ impl DaemonApp {
             tracing::debug!(queue = %queue_id, paused_rows, "scheduled window exit paused queued jobs");
         }
 
-        let targets: Vec<JobId> = {
-            let map = self.active.lock().map(|m| {
-                m.keys()
-                    .filter(|id| inflight.iter().any(|s| s == &id.to_string()))
+        let qid_owned = queue_id.to_owned();
+        let inflight: HashSet<String> = self
+            .db
+            .call(move |s| s.inflight_job_ids_for_queue(&qid_owned))
+            .await
+            .unwrap_or_default()
+            .into_iter()
+            .collect();
+
+        let handles: Vec<(JobId, watch::Sender<bool>, JoinHandle<()>)> = self
+            .active
+            .lock()
+            .map(|mut map| {
+                let ids: Vec<JobId> = map
+                    .keys()
+                    .filter(|id| inflight.contains(&id.to_string()))
                     .copied()
-                    .collect()
-            });
-            map.unwrap_or_default()
-        };
-        for id in targets {
-            let _ = self.clone().pause_job(id).await;
+                    .collect();
+                let handles: Vec<(JobId, watch::Sender<bool>, JoinHandle<()>)> = ids
+                    .into_iter()
+                    .filter_map(|id| map.remove(&id).map(|aj| (id, aj.cancel_tx, aj.join)))
+                    .collect();
+                // Sleep inhibition serializes with the active map.
+                if map.is_empty() {
+                    self.sleep_inhibitor.release();
+                }
+                handles
+            })
+            .unwrap_or_default();
+
+        for (_, tx, _) in &handles {
+            let _ = tx.send(true);
+        }
+        for (id, _, join) in handles {
+            let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
+            self.emit_job_updated(id).await;
+        }
+
+        if self.active.lock().is_ok_and(|m| m.is_empty()) {
+            trim_idle_memory();
         }
         self.pump_scheduler().await;
     }
@@ -1161,7 +1257,16 @@ impl DaemonApp {
         job_id: JobId,
         mode: DeleteMode,
     ) -> Result<(), ProtocolError> {
-        if let Some(aj) = self.active.lock().ok().and_then(|mut m| m.remove(&job_id)) {
+        let removed_active = self.active.lock().ok().and_then(|mut m| {
+            let aj = m.remove(&job_id);
+            // Sleep inhibition serializes with the active map: never linger after
+            // deleting the sole running job.
+            if m.is_empty() {
+                self.sleep_inhibitor.release();
+            }
+            aj
+        });
+        if let Some(aj) = removed_active {
             let _ = aj.cancel_tx.send(true);
             let _ = tokio::time::timeout(Duration::from_secs(5), aj.join).await;
         }
@@ -1182,7 +1287,6 @@ impl DaemonApp {
     }
 
     pub async fn pump_scheduler(self: &Arc<Self>) {
-        // P0: never (re)start queued jobs once shutdown has been requested.
         if *self.shutdown_tx.borrow() {
             return;
         }
@@ -1192,6 +1296,7 @@ impl DaemonApp {
             return;
         }
         let slots = max_active - current_active;
+        let epoch = self.pause_epoch.load(Ordering::Acquire);
 
         let queued = self
             .db
@@ -1210,30 +1315,29 @@ impl DaemonApp {
         };
 
         for stored in jobs {
-            self.spawn_job(stored);
+            self.spawn_job(stored, epoch);
         }
     }
 
-    fn spawn_job(self: &Arc<Self>, stored: dlm_storage::StoredJob) {
-        // Runs as its own detached task on purpose: if `pump_scheduler()`
-        // awaited an `async fn spawn_job` future, the async recursion
-        // pump -> spawn_job -> (job task) -> finish_job -> pump would form an
-        // opaque-type cycle that makes the job task future `!Send` and the
-        // `tokio::spawn` below impossible to satisfy.
+    fn spawn_job(self: &Arc<Self>, stored: dlm_storage::StoredJob, expected_epoch: u64) {
+        // Detached task prevents an opaque-future async recursion cycle:
+        // pump -> spawn_job -> (job task) -> finish_job -> pump.
         let app = Arc::clone(self);
         tokio::spawn(async move {
-            Self::spawn_job_task(&app, stored).await;
+            Self::spawn_job_task(&app, stored, expected_epoch).await;
         });
     }
 
-    async fn spawn_job_task(self: &Arc<Self>, stored: dlm_storage::StoredJob) {
+    async fn spawn_job_task(self: &Arc<Self>, stored: dlm_storage::StoredJob, expected_epoch: u64) {
         let job_id = stored.summary.id;
-        let already = self.active.lock().map_or(true, |m| m.contains_key(&job_id));
-        if already {
+        if *self.shutdown_tx.borrow() || self.pause_epoch.load(Ordering::Acquire) != expected_epoch
+        {
+            return;
+        }
+        if self.active.lock().map_or(true, |m| m.contains_key(&job_id)) {
             return;
         }
 
-        // Guard against starting when disk space is below configured reserve.
         let save_dir = PathBuf::from(&stored.summary.save_dir);
         let min_free = self.settings.read().await.min_free_disk_bytes;
         if let Some(avail) = self.disk_cache.remaining_bytes(&save_dir)
@@ -1264,8 +1368,10 @@ impl DaemonApp {
             .await
             .unwrap_or_default();
 
-        let engine_http1 = self.engine_config.read().await.force_http1_for_segments;
-        let spec = job_spec_from_stored(&stored, segs, engine_http1);
+        // Re-check epoch and active map right before committing into `self.active`.
+        let config = self.engine_config.read().await.clone();
+        let client = self.http_client.read().await.clone();
+        let spec = job_spec_from_stored(&stored, segs, config.force_http1_for_segments);
 
         let (cancel_tx, cancel_rx) = watch::channel(false);
         let job_limiter = SpeedLimiter::new(spec.speed_limit_bps);
@@ -1276,25 +1382,30 @@ impl DaemonApp {
             bg_tx: self.bg_tx.clone(),
         });
 
-        let app = Arc::clone(self);
-        let config = self.engine_config.read().await.clone();
-        let client = self.http_client.read().await.clone();
-        let policy = self.host_policy.clone();
-        let g_budget = self.global_budget.clone();
-        let g_limiter = Arc::clone(&self.global_limiter);
-        let j_limiter = Arc::clone(&job_limiter);
-
-        let join = tokio::spawn(async move {
-            let outcome = run_job(
-                config, client, policy, g_budget, g_limiter, j_limiter, spec, cancel_rx, callbacks,
-            )
-            .await;
-
-            app.finish_job(job_id, outcome).await;
-        });
-
-        if let Ok(mut map) = self.active.lock() {
-            let was_empty = map.is_empty();
+        {
+            let Ok(mut map) = self.active.lock() else {
+                return;
+            };
+            if *self.shutdown_tx.borrow()
+                || self.pause_epoch.load(Ordering::Acquire) != expected_epoch
+                || map.contains_key(&job_id)
+            {
+                return;
+            }
+            let empty = map.is_empty();
+            let app = Arc::clone(self);
+            let policy = self.host_policy.clone();
+            let g_budget = self.global_budget.clone();
+            let g_limiter = Arc::clone(&self.global_limiter);
+            let j_limiter = Arc::clone(&job_limiter);
+            let join = tokio::spawn(async move {
+                let outcome = run_job(
+                    config, client, policy, g_budget, g_limiter, j_limiter, spec, cancel_rx,
+                    callbacks,
+                )
+                .await;
+                app.finish_job(job_id, outcome).await;
+            });
             map.insert(
                 job_id,
                 ActiveJob {
@@ -1304,9 +1415,10 @@ impl DaemonApp {
                     join,
                 },
             );
-            drop(map);
-            // Keep the machine awake while at least one download is running.
-            if was_empty {
+            // Sleep inhibition strictly serializes with the active map: acquire
+            // while still holding the lock so a concurrently finishing job can
+            // never call `release()` before this `acquire()`.
+            if empty {
                 self.sleep_inhibitor.acquire();
             }
         }
@@ -1315,6 +1427,12 @@ impl DaemonApp {
     async fn finish_job(self: &Arc<Self>, job_id: JobId, outcome: JobOutcome) {
         if let Ok(mut map) = self.active.lock() {
             map.remove(&job_id);
+            // Sleep inhibition serializes with the active map: releasing while
+            // holding the lock prevents a concurrent `acquire()` from racing past
+            // a later `map.is_empty()` re-check.
+            if map.is_empty() {
+                self.sleep_inhibitor.release();
+            }
         }
         let now = now_unix();
         let keep_secrets = self.settings.read().await.keep_secrets_after_completion;
@@ -1325,14 +1443,11 @@ impl DaemonApp {
         self.emit_job_updated(job_id).await;
         self.pump_scheduler().await;
 
-        let active_left = self.active.lock().map_or(0, |m| m.len());
-        if active_left == 0 {
+        if self.active.lock().is_ok_and(|m| m.is_empty()) {
             trim_idle_memory();
-            self.sleep_inhibitor.release();
         }
     }
 
-    /// Persists a finished job's final state (DB rows + final checkpoint).
     async fn persist_job_outcome(
         &self,
         job_id: JobId,
@@ -1347,6 +1462,8 @@ impl DaemonApp {
                 actual_checksum,
                 segments,
             } => {
+                let supports_ranges =
+                    !segments.is_empty() && segments.iter().all(|s| s.end_byte.is_some());
                 let _ = self
                     .db
                     .call(move |s| {
@@ -1355,7 +1472,7 @@ impl DaemonApp {
                             &CheckpointMeta {
                                 final_url: &final_url,
                                 total_bytes: Some(total_bytes),
-                                supports_ranges: true,
+                                supports_ranges,
                                 etag: None,
                                 etag_is_strong: false,
                                 last_modified: None,
@@ -1486,8 +1603,7 @@ async fn run_media_download(
     use dlm_protocols::ProtocolAdapterError;
 
     if dlm_protocols::find_tool("yt-dlp").is_some() {
-        // Wave 1: forward the configured proxy to yt-dlp without ever logging
-        // credentials (the endpoint URL contains no embedded auth).
+        // Endpoint URL contains no embedded credentials (never leaked via argv/`ps`).
         let proxy_url = app
             .engine_config
             .read()
@@ -1522,31 +1638,29 @@ async fn run_media_download(
             }
         })
         .await?;
-        // yt-dlp writes its own file(s); byte count is not exposed portably.
         return Ok(0);
     }
 
-    // yt-dlp missing: fall back to direct manifest segment streaming.
     let url_path = url.split(['?', '#']).next().unwrap_or(url);
-    let is_hls = std::path::Path::new(url_path)
+    let is_hls = Path::new(url_path)
         .extension()
         .is_some_and(|e| e.eq_ignore_ascii_case("m3u8"));
-    let is_dash = std::path::Path::new(url_path)
+    let is_dash = Path::new(url_path)
         .extension()
         .is_some_and(|e| e.eq_ignore_ascii_case("mpd"));
     if !is_hls && !is_dash {
         return Err(ProtocolAdapterError::ToolNotFound("yt-dlp".to_owned()));
     }
 
+    let read_timeout = app.engine_config.read().await.read_stall_timeout;
     let base = Url::parse(url).map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))?;
     let base_headers = client.build_headers(referer, user_agent, headers);
-    let manifest = fetch_capped_text(client, &base, &base_headers).await?;
+    let manifest = fetch_capped_text(client, &base, &base_headers, read_timeout, cancel).await?;
 
     let media = if is_hls {
         match dlm_protocols::parse_hls_playlist(&manifest, &base)? {
             dlm_protocols::HlsPlaylist::Media(m) => m,
             dlm_protocols::HlsPlaylist::Master { variants, .. } => {
-                // Follow ONE level of master -> media indirection only.
                 let best = variants.first().ok_or_else(|| {
                     ProtocolAdapterError::MalformedManifest(
                         "master playlist has no variants".to_owned(),
@@ -1554,7 +1668,8 @@ async fn run_media_download(
                 })?;
                 let vurl = Url::parse(&best.url)
                     .map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))?;
-                let body = fetch_capped_text(client, &vurl, &base_headers).await?;
+                let body =
+                    fetch_capped_text(client, &vurl, &base_headers, read_timeout, cancel).await?;
                 match dlm_protocols::parse_hls_playlist(&body, &vurl)? {
                     dlm_protocols::HlsPlaylist::Media(m) => m,
                     dlm_protocols::HlsPlaylist::Master { .. } => {
@@ -1584,14 +1699,18 @@ async fn run_media_download(
         }
     };
 
-    // AES-128 segments carry their key reference and are decrypted inline by
-    // the parallel fetcher; any other method (SAMPLE-AES, DRM) is refused.
     if let Some(method) = &media.encryption_method
         && method != "AES-128"
     {
         return Err(ProtocolAdapterError::UnsupportedEncryption(method.clone()));
     }
 
+    let concurrency = {
+        let settings = app.settings.read().await;
+        usize::from(settings.default_connections_per_job.clamp(1, 16))
+    };
+    let active_conns = u8::try_from(concurrency).unwrap_or(1);
+
     let plan = dlm_protocols::SegmentDownloadPlan {
         init_segment: media.init_map,
         segments: media.segments,
@@ -1607,17 +1726,13 @@ async fn run_media_download(
             total_bytes: None,
             speed_bps: p.speed_bps,
             eta_seconds: None,
-            active_connections: 1,
+            active_connections: active_conns,
             segments: Vec::new(),
         };
         if let Ok(mut guard) = tick_ref.lock() {
             *guard = Some(t);
         }
     };
-    let concurrency = {
-        let settings = app.settings.read().await;
-        usize::from(settings.default_connections_per_job.clamp(1, 16))
-    };
     dlm_protocols::download_segments_parallel(
         client,
         &app.global_limiter,
@@ -1632,22 +1747,31 @@ async fn run_media_download(
     .await
 }
 
-/// Fetches a manifest body with a hard byte cap so a hostile server can never OOM the daemon.
+/// Fetches a manifest body with a hard byte cap, read-stall timeout, and cancel support.
 async fn fetch_capped_text(
     client: &HttpClient,
     url: &Url,
     headers: &reqwest::header::HeaderMap,
+    read_timeout: Duration,
+    cancel: &mut watch::Receiver<bool>,
 ) -> Result<String, dlm_protocols::ProtocolAdapterError> {
     use dlm_protocols::ProtocolAdapterError;
 
-    let redirected = client
-        .send_following_redirects(
-            reqwest::Method::GET,
-            url.clone(),
-            headers,
-            &reqwest::header::HeaderMap::new(),
-        )
-        .await?;
+    // E0716: the inline `&HeaderMap::new()` temporary would be freed before the
+    // select-polled future is done using it; bind it so it outlives the select!.
+    let empty_extra_headers = reqwest::header::HeaderMap::new();
+    let redirected = tokio::select! {
+        res = tokio::time::timeout(
+            read_timeout,
+            client.send_following_redirects(
+                reqwest::Method::GET,
+                url.clone(),
+                headers,
+                &empty_extra_headers,
+            ),
+        ) => res.map_err(|_| ProtocolAdapterError::Core(dlm_core::CoreError::Timeout))??,
+        _ = cancel.changed() => return Err(ProtocolAdapterError::Cancelled),
+    };
     let mut resp = redirected.response;
     let status = resp.status();
     if matches!(status.as_u16(), 401 | 403 | 407) {
@@ -1665,11 +1789,17 @@ async fn fetch_capped_text(
     }
 
     let mut out = Vec::new();
-    while let Some(chunk) = resp
-        .chunk()
-        .await
-        .map_err(|e| dlm_core::http_client::map_reqwest_err(&e))?
-    {
+    loop {
+        let next = tokio::select! {
+            res = tokio::time::timeout(read_timeout, resp.chunk()) => {
+                res.map_err(|_| ProtocolAdapterError::Core(dlm_core::CoreError::Timeout))?
+                    .map_err(|e| dlm_core::http_client::map_reqwest_err(&e))?
+            }
+            _ = cancel.changed() => return Err(ProtocolAdapterError::Cancelled),
+        };
+        let Some(chunk) = next else {
+            break;
+        };
         if out.len().saturating_add(chunk.len()) > dlm_protocols::limits::MAX_MANIFEST_BYTES {
             return Err(ProtocolAdapterError::ManifestTooLarge(
                 dlm_protocols::limits::MAX_MANIFEST_BYTES,
@@ -1680,13 +1810,53 @@ async fn fetch_capped_text(
     Ok(String::from_utf8_lossy(&out).into_owned())
 }
 
+async fn load_reserved_filenames(
+    db: &AsyncDb,
+    save_dir: &str,
+) -> Result<HashSet<String>, ProtocolError> {
+    let dir_owned = save_dir.to_owned();
+    db.call(move |s| {
+        let mut stmt = s
+            .conn()
+            .prepare("SELECT LOWER(filename) FROM jobs WHERE LOWER(save_dir) = LOWER(?1)")?;
+        let names = stmt
+            .query_map([dir_owned], |r| r.get::<_, String>(0))?
+            .collect::<Result<HashSet<_>, _>>()?;
+        Ok(names)
+    })
+    .await
+    .map_err(|e| storage_err(&e))
+}
+
 fn spawn_bg_writer(app: Arc<DaemonApp>, mut rx: mpsc::Receiver<BgWork>) {
     tokio::spawn(async move {
         while let Some(work) = rx.recv().await {
             let now = now_unix();
             match work {
                 BgWork::Checkpoint { job_id, payload } => {
-                    let _ = persist_checkpoint(&app.db, job_id, payload, now).await;
+                    // Only commit periodic checkpoints while the row is still in an active phase;
+                    // `persist_job_outcome` already writes the authoritative final checkpoint.
+                    let is_active = app
+                        .db
+                        .call(move |s| {
+                            let st: Option<String> = s
+                                .conn()
+                                .query_row(
+                                    "SELECT state FROM jobs WHERE id = ?1",
+                                    [job_id.to_string()],
+                                    |r| r.get(0),
+                                )
+                                .ok();
+                            Ok(matches!(
+                                st.as_deref(),
+                                Some("probing" | "downloading" | "verifying")
+                            ))
+                        })
+                        .await
+                        .unwrap_or(false);
+                    if is_active {
+                        let _ = persist_checkpoint(&app.db, job_id, payload, now).await;
+                    }
                 }
                 BgWork::StateChange {
                     job_id,
@@ -1695,6 +1865,8 @@ fn spawn_bg_writer(app: Arc<DaemonApp>, mut rx: mpsc::Receiver<BgWork>) {
                     total_bytes,
                     mime_type,
                 } => {
+                    // Only advance active-phase rows so delayed `on_state(Downloading)`
+                    // never resurrects a paused, failed, completed, or auth-blocked job.
                     let _ = app
                         .db
                         .call(move |s| {
@@ -1704,7 +1876,8 @@ fn spawn_bg_writer(app: Arc<DaemonApp>, mut rx: mpsc::Receiver<BgWork>) {
                                      total_bytes = COALESCE(?3, total_bytes),
                                      mime_type = COALESCE(?4, mime_type),
                                      updated_at = ?5
-                                 WHERE id = ?6",
+                                 WHERE id = ?6
+                                   AND state IN ('queued','probing','downloading','verifying')",
                                 (
                                     state.as_db_str().to_owned(),
                                     final_url,
@@ -1723,26 +1896,39 @@ fn spawn_bg_writer(app: Arc<DaemonApp>, mut rx: mpsc::Receiver<BgWork>) {
     });
 }
 
-/// Periodically persists per-host connection caps learned from 429/503
-/// back-off so a daemon restart re-seeds them (`seed_host_cap`) instead of
-/// hammering a rate-limited server at full concurrency again.
 fn spawn_host_cap_persister(app: Arc<DaemonApp>) {
     tokio::spawn(async move {
         let mut tick = tokio::time::interval(Duration::from_secs(30));
         tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
         let mut shutdown = app.shutdown_tx.subscribe();
+        let mut seen: HashMap<String, u8> = HashMap::new();
 
         loop {
             tokio::select! {
                 _ = tick.tick() => {
-                    for (host, cap) in app.host_policy.snapshot_active_caps() {
+                    let active = app.host_policy.snapshot_active_caps();
+                    let active_hosts: HashSet<String> =
+                        active.iter().map(|(h, _)| h.clone()).collect();
+                    seen.retain(|h, _| active_hosts.contains(h));
+
+                    let now = now_unix();
+                    for (host, cap) in active {
+                        if seen.get(&host) == Some(&cap) {
+                            continue;
+                        }
+                        let host_key = host.clone();
                         let host_for_err = host.clone();
                         let res = app
                             .db
-                            .call(move |s| s.upsert_host_cap(&host, cap, None))
+                            .call(move |s| s.upsert_host_cap(&host, cap, Some(now)))
                             .await;
-                        if let Err(e) = res {
-                            tracing::debug!("host cap persist failed for {host_for_err}: {e}");
+                        match res {
+                            Ok(()) => {
+                                seen.insert(host_key, cap);
+                            }
+                            Err(e) => {
+                                tracing::debug!("host cap persist failed for {host_for_err}: {e}");
+                            }
                         }
                     }
                 }
@@ -1778,16 +1964,16 @@ fn spawn_progress_broadcaster(app: Arc<DaemonApp>) {
                                 && let Some(t) = g.as_ref()
                             {
                                 total_speed = total_speed.saturating_add(t.speed_bps);
-                                    jobs.push(JobProgress {
-                                        id,
-                                        state: t.state,
-                                        downloaded_bytes: t.downloaded_bytes,
-                                        total_bytes: t.total_bytes,
-                                        speed_bps: t.speed_bps,
-                                        eta_seconds: t.eta_seconds,
-                                        active_connections: t.active_connections,
-                                        segments: t.segments.clone(),
-                                    });
+                                jobs.push(JobProgress {
+                                    id,
+                                    state: t.state,
+                                    downloaded_bytes: t.downloaded_bytes,
+                                    total_bytes: t.total_bytes,
+                                    speed_bps: t.speed_bps,
+                                    eta_seconds: t.eta_seconds,
+                                    active_connections: t.active_connections,
+                                    segments: t.segments.clone(),
+                                });
                             }
                         }
                     }
@@ -1852,11 +2038,13 @@ fn rusqlite_params_limit(
     now: i64,
     job_id: JobId,
 ) -> (Option<i64>, i64, String) {
-    (limit.map(|v| v as i64), now, job_id.to_string())
+    (
+        limit.map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
+        now,
+        job_id.to_string(),
+    )
 }
 
-/// Rebuilds the run spec for a stored job, attaching the checkpoint segments
-/// as a `ResumeState` when the server supports ranges and bytes were flushed.
 fn job_spec_from_stored(
     stored: &dlm_storage::StoredJob,
     segs: Vec<dlm_proto::SegmentSnapshot>,
@@ -1900,6 +2088,7 @@ fn job_spec_from_stored(
         mirrors: stored.mirrors.clone(),
         resume,
         force_http1,
+        initial_probe: None,
     }
 }
 
@@ -1911,10 +2100,16 @@ fn remove_regular_file(path: &Path) {
     }
 }
 
-/// Validates up to 16 user-supplied mirror URLs (http/https only).
 fn validate_mirrors(mirrors: Vec<String>) -> Result<Vec<String>, ProtocolError> {
-    let mut validated = Vec::with_capacity(mirrors.len().min(16));
-    for m in mirrors.into_iter().take(16) {
+    if mirrors.len() > MAX_MIRRORS {
+        tracing::warn!(
+            provided = mirrors.len(),
+            max = MAX_MIRRORS,
+            "ignoring excess mirror URLs beyond cap"
+        );
+    }
+    let mut validated = Vec::with_capacity(mirrors.len().min(MAX_MIRRORS));
+    for m in mirrors.into_iter().take(MAX_MIRRORS) {
         HttpClient::validate_url(&m).map_err(|e| e.to_protocol_error())?;
         validated.push(m);
     }
@@ -1928,7 +2123,7 @@ fn storage_err(e: &StorageError) -> ProtocolError {
 pub fn now_unix() -> i64 {
     SystemTime::now()
         .duration_since(UNIX_EPOCH)
-        .map_or(0, |d| d.as_secs() as i64)
+        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
 }
 
 pub const fn sub_queue_cap() -> usize {
diff --git a/tests/integration/tests/bench_local.rs b/tests/integration/tests/bench_local.rs
index b14cdf7..e9d665c 100644
--- a/tests/integration/tests/bench_local.rs
+++ b/tests/integration/tests/bench_local.rs
@@ -126,7 +126,11 @@ async fn run_once(
     expected_sha: &str,
     dir: &std::path::Path,
 ) -> f64 {
-    let cfg = EngineConfig::default(); // force_http1_for_segments = true
+    // force_http1_for_segments = true
+    let cfg = EngineConfig {
+        single_job_mode: true,
+        ..EngineConfig::default()
+    };
     let client = HttpClient::new(&cfg).unwrap_or_else(|e| panic!("client: {e}"));
     let final_path: PathBuf = dir.join(format!("bench_{conns}.bin"));
     let spec = JobSpec {
@@ -143,6 +147,7 @@ async fn run_once(
         mirrors: Vec::new(),
         resume: None,
         force_http1: true,
+        initial_probe: None,
     };
 
     let (_tx, rx) = watch::channel(false);
diff --git a/tests/integration/tests/segmented_resume.rs b/tests/integration/tests/segmented_resume.rs
index 381a9c6..9733010 100644
--- a/tests/integration/tests/segmented_resume.rs
+++ b/tests/integration/tests/segmented_resume.rs
@@ -150,6 +150,7 @@ async fn resumes_after_midstream_drop_and_matches_sha256() {
         mirrors: Vec::new(),
         resume: None,
         force_http1: true,
+        initial_probe: None,
     };
 
     let (_tx, rx) = watch::channel(false);
@@ -232,6 +233,7 @@ async fn detects_cloudflare_html_challenge_instead_of_saving_iso() {
         mirrors: Vec::new(),
         resume: None,
         force_http1: true,
+        initial_probe: None,
     };
     let (_tx, rx) = watch::channel(false);
     let cb = Arc::new(CaptureCallbacks {
