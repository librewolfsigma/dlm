//! Shell-free OS post-queue actions (triggered only when a scheduled queue drains cleanly).

use dlm_proto::PostAction;
use std::process::{Command, Stdio};

pub fn execute_post_action(action: PostAction, shutdown_tx: &tokio::sync::watch::Sender<bool>) {
    tracing::info!("executing queue post-action: {}", action.as_db_str());
    match action {
        PostAction::None => {}
        PostAction::Exit => {
            let _ = shutdown_tx.send(true);
        }
        PostAction::Sleep => spawn_platform_sleep(),
        PostAction::Hibernate => spawn_platform_hibernate(),
        PostAction::Shutdown => spawn_platform_shutdown(),
    }
}

fn spawn_quiet(exe: &str, args: &[&str]) {
    let res = Command::new(exe)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    if let Err(e) = res {
        tracing::warn!("post-action `{exe}` failed to launch: {e}");
    }
}

#[cfg(target_os = "linux")]
fn spawn_platform_sleep() {
    spawn_quiet("systemctl", &["suspend"]);
}
#[cfg(target_os = "linux")]
fn spawn_platform_hibernate() {
    spawn_quiet("systemctl", &["hibernate"]);
}
#[cfg(target_os = "linux")]
fn spawn_platform_shutdown() {
    spawn_quiet("systemctl", &["poweroff"]);
}

#[cfg(target_os = "macos")]
fn spawn_platform_sleep() {
    spawn_quiet("pmset", &["sleepnow"]);
}
#[cfg(target_os = "macos")]
fn spawn_platform_hibernate() {
    // macOS exposes no user-space hibernate toggle; log the fallback clearly.
    tracing::warn!("hibernate requested on macOS: falling back to `pmset sleepnow` (plain sleep)");
    spawn_quiet("pmset", &["sleepnow"]);
}
#[cfg(target_os = "macos")]
fn spawn_platform_shutdown() {
    spawn_quiet(
        "osascript",
        &["-e", "tell app \"System Events\" to shut down"],
    );
}

#[cfg(windows)]
fn spawn_platform_sleep() {
    #[allow(unsafe_code)]
    // SAFETY: plain bool flags, no pointers. bHibernate=false, bForce=false,
    // bWakeupEventsDisabled=false. Replaces the fragile rundll32 invocation.
    unsafe {
        let _ = windows_sys::Win32::System::Power::SetSuspendState(false, false, false);
    }
}
#[cfg(windows)]
fn spawn_platform_hibernate() {
    #[allow(unsafe_code)]
    // SAFETY: plain bool flags, no pointers. bHibernate=true, bForce=false,
    // bWakeupEventsDisabled=false.
    unsafe {
        let _ = windows_sys::Win32::System::Power::SetSuspendState(true, false, false);
    }
}
#[cfg(windows)]
fn spawn_platform_shutdown() {
    spawn_quiet("shutdown.exe", &["/s", "/t", "30"]);
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn spawn_platform_sleep() {}
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn spawn_platform_hibernate() {}
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn spawn_platform_shutdown() {}
