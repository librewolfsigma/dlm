//! Sleep inhibition while downloads are active (Phase 6 Windows/Linux parity).
//!
//! A dedicated OS thread owns the platform handle so blocking FFI and child
//! processes never touch Tokio workers:
//! - Windows: `SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)`.
//! - macOS:   `caffeinate -dims` child process.
//! - Linux:   `systemd-inhibit --what=sleep` child process (no-op when absent).

use std::process::{Command, Stdio};
use std::sync::mpsc::{Sender, channel};
use std::thread::JoinHandle;

#[derive(Debug)]
enum PowerMsg {
    Acquire,
    Release,
}

/// Best-effort, restart-tolerant sleep inhibitor. All methods are infallible:
/// failure to inhibit is logged, never propagated (downloads still run).
#[derive(Debug)]
pub struct SleepInhibitor {
    tx: Option<Sender<PowerMsg>>,
    join: Option<JoinHandle<()>>,
}

impl SleepInhibitor {
    pub fn spawn() -> Self {
        let (tx, rx) = channel::<PowerMsg>();
        let join = std::thread::Builder::new()
            .name("dlm-sleep-inhibit".to_owned())
            .spawn(move || inhibit_thread(rx))
            .ok();
        Self { tx: Some(tx), join }
    }

    pub fn acquire(&self) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(PowerMsg::Acquire);
        }
    }

    pub fn release(&self) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(PowerMsg::Release);
        }
    }
}

impl Drop for SleepInhibitor {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

fn inhibit_thread(rx: std::sync::mpsc::Receiver<PowerMsg>) {
    let mut handle: Option<InhibitGuard> = None;
    for msg in rx {
        match msg {
            PowerMsg::Acquire => {
                if handle.is_none() {
                    handle = acquire_impl();
                }
            }
            PowerMsg::Release => {
                // Dropping the guard releases the platform inhibition.
                handle = None;
            }
        }
    }
    drop(handle);
}

/// Platform inhibition token. Dropping the guard releases the platform
/// inhibition (kills the helper process on Unix, resets thread state on Windows).
struct InhibitGuard {
    #[cfg(unix)]
    child: Option<std::process::Child>,
}

impl Drop for InhibitGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Power::{ES_CONTINUOUS, SetThreadExecutionState};
            #[allow(unsafe_code)]
            // SAFETY: reset-only call on the dedicated power thread; no pointers.
            unsafe {
                SetThreadExecutionState(ES_CONTINUOUS);
            }
        }
        tracing::info!("sleep inhibition released");
    }
}

#[cfg(windows)]
fn acquire_impl() -> Option<InhibitGuard> {
    use windows_sys::Win32::System::Power::{
        ES_CONTINUOUS, ES_SYSTEM_REQUIRED, SetThreadExecutionState,
    };
    #[allow(unsafe_code)]
    // SAFETY: `SetThreadExecutionState` takes no pointers and runs on the
    // dedicated power thread this module owns.
    let prev = unsafe { SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED) };
    if prev == 0 {
        tracing::warn!("SetThreadExecutionState failed; sleep inhibition unavailable");
        return None;
    }
    tracing::info!("sleep inhibition acquired (Windows thread execution state)");
    Some(InhibitGuard { child: None })
}

#[cfg(target_os = "macos")]
fn acquire_impl() -> Option<InhibitGuard> {
    let child = Command::new("caffeinate")
        .args(["-dims"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    match child {
        Ok(c) => {
            tracing::info!("sleep inhibition acquired via caffeinate (pid {})", c.id());
            Some(InhibitGuard { child: Some(c) })
        }
        Err(e) => {
            tracing::warn!("caffeinate spawn failed: {e}");
            None
        }
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn acquire_impl() -> Option<InhibitGuard> {
    // systemd-inhibit holds the logind sleep lock for as long as it runs.
    let spawned = Command::new("systemd-inhibit")
        .args([
            "--what=sleep",
            "--who=dlm",
            "--why=active downloads",
            "sleep",
            "infinity",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    if let Ok(c) = spawned {
        tracing::info!(
            "sleep inhibition acquired via systemd-inhibit (pid {})",
            c.id()
        );
        return Some(InhibitGuard { child: Some(c) });
    }
    // Non-systemd environments (containers, alpine, CI): fine to skip.
    tracing::debug!("systemd-inhibit unavailable; sleep inhibition skipped");
    None
}

#[cfg(not(any(unix, windows)))]
fn acquire_impl() -> Option<InhibitGuard> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inhibitor_survives_acquire_release_cycle() {
        let inh = SleepInhibitor::spawn();
        inh.acquire();
        inh.release();
        inh.acquire();
        inh.release();
        drop(inh);
    }
}
