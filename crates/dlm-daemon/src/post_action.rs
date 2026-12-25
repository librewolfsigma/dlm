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
    spawn_quiet("rundll32.exe", &["powrprof.dll,SetSuspendState", "0,1,0"]);
}
#[cfg(windows)]
fn spawn_platform_hibernate() {
    spawn_quiet("shutdown.exe", &["/h"]);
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
