//! Launches sibling `dlm-daemon` completely detached with null stdio
//! (inheriting stdout would corrupt Chrome/Firefox Native Messaging framing!).

use std::io;
use std::path::PathBuf;
use std::process::{Command, Stdio};

pub fn spawn_daemon_detached() -> io::Result<()> {
    let exe = daemon_binary_path()?;
    let mut cmd = Command::new(exe);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NO_WINDOW);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    cmd.spawn().map(|_| ())
}

fn daemon_binary_path() -> io::Result<PathBuf> {
    let self_exe = std::env::current_exe()?;
    let dir = self_exe
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing executable directory"))?;
    let name = if cfg!(windows) {
        "dlm-daemon.exe"
    } else {
        "dlm-daemon"
    };
    Ok(dir.join(name))
}
