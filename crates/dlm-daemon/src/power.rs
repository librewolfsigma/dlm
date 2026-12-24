//! Prevents OS idle sleep while downloads are actively running (screen may still dim/lock).

#[derive(Debug)]
pub struct SleepInhibitor {
    #[cfg(windows)]
    tx: Option<std::sync::mpsc::Sender<bool>>,
    #[cfg(unix)]
    child: Option<std::process::Child>,
    active: bool,
}

impl Default for SleepInhibitor {
    fn default() -> Self {
        Self::new()
    }
}

impl SleepInhibitor {
    pub fn new() -> Self {
        #[cfg(windows)]
        {
            let (tx, rx) = std::sync::mpsc::channel::<bool>();
            // ES_CONTINUOUS is thread-affine on Windows: always update on ONE dedicated thread.
            let _ = std::thread::Builder::new()
                .name("dlm-power".to_owned())
                .spawn(move || windows_power_thread(rx));
            return Self {
                tx: Some(tx),
                active: false,
            };
        }
        #[cfg(unix)]
        {
            Self {
                child: None,
                active: false,
            }
        }
    }

    pub fn set_active(&mut self, should_inhibit: bool) {
        if self.active == should_inhibit {
            return;
        }
        self.active = should_inhibit;

        #[cfg(windows)]
        if let Some(tx) = &self.tx {
            let _ = tx.send(should_inhibit);
        }

        #[cfg(unix)]
        {
            self.release_unix();
            if should_inhibit {
                self.child = spawn_unix_inhibitor();
            }
        }
    }

    #[cfg(unix)]
    fn release_unix(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for SleepInhibitor {
    fn drop(&mut self) {
        self.set_active(false);
    }
}

#[cfg(windows)]
fn windows_power_thread(rx: std::sync::mpsc::Receiver<bool>) {
    use windows_sys::Win32::System::Power::{
        ES_CONTINUOUS, ES_SYSTEM_REQUIRED, SetThreadExecutionState,
    };
    while let Ok(inhibit) = rx.recv() {
        let flags = if inhibit {
            ES_CONTINUOUS | ES_SYSTEM_REQUIRED
        } else {
            ES_CONTINUOUS
        };
        #[allow(unsafe_code)]
        // SAFETY: SetThreadExecutionState takes plain bitflags and has no pointer arguments.
        unsafe {
            let _ = SetThreadExecutionState(flags);
        }
    }
    #[allow(unsafe_code)]
    unsafe {
        let _ = SetThreadExecutionState(ES_CONTINUOUS);
    }
}

#[cfg(target_os = "macos")]
fn spawn_unix_inhibitor() -> Option<std::process::Child> {
    use std::process::{Command, Stdio};
    let pid = std::process::id().to_string();
    Command::new("caffeinate")
        .args(["-i", "-w", &pid])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()
}

#[cfg(all(unix, not(target_os = "macos")))]
fn spawn_unix_inhibitor() -> Option<std::process::Child> {
    use std::process::{Command, Stdio};
    Command::new("systemd-inhibit")
        .args([
            "--what=sleep",
            "--who=DLM",
            "--why=Active downloads in progress",
            "--mode=block",
            "sleep",
            "infinity",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()
}
