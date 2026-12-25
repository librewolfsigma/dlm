//! Cross-platform IPC listener enforcing single-instance startup and local-only clients.

use crate::endpoint::IpcPaths;
use crate::error::IpcError;
use crate::stream::IpcStream;

#[cfg(unix)]
pub struct IpcListener {
    listener: tokio::net::UnixListener,
    socket_path: std::path::PathBuf,
}

#[cfg(unix)]
impl std::fmt::Debug for IpcListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcListener")
            .field("socket_path", &self.socket_path)
            .finish_non_exhaustive()
    }
}

#[cfg(unix)]
impl IpcListener {
    pub fn bind(paths: &IpcPaths) -> Result<Self, IpcError> {
        use std::os::unix::fs::PermissionsExt;

        if let Some(parent) = paths.socket_path.parent() {
            crate::endpoint::ensure_private_dir(parent)?;
        }

        if paths.socket_path.exists() {
            // If another daemon responds, abort cleanly; otherwise clean up stale socket file.
            if std::os::unix::net::UnixStream::connect(&paths.socket_path).is_ok() {
                return Err(IpcError::AlreadyRunning(paths.endpoint.clone()));
            }
            let _ = std::fs::remove_file(&paths.socket_path);
        }

        let listener = tokio::net::UnixListener::bind(&paths.socket_path)?;
        std::fs::set_permissions(&paths.socket_path, std::fs::Permissions::from_mode(0o600))?;
        Ok(Self {
            listener,
            socket_path: paths.socket_path.clone(),
        })
    }

    pub async fn accept(&mut self) -> Result<IpcStream, IpcError> {
        let (stream, _addr) = self.listener.accept().await?;
        Ok(IpcStream::Unix(stream))
    }
}

#[cfg(unix)]
impl Drop for IpcListener {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

#[cfg(windows)]
pub struct IpcListener {
    pipe_name: String,
    pending: tokio::net::windows::named_pipe::NamedPipeServer,
}

#[cfg(windows)]
impl std::fmt::Debug for IpcListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IpcListener")
            .field("pipe_name", &self.pipe_name)
            // `pending` (NamedPipeServer) omitted: no readable diagnostics.
            .finish_non_exhaustive()
    }
}

#[cfg(windows)]
impl IpcListener {
    pub fn bind(paths: &IpcPaths) -> Result<Self, IpcError> {
        let pending = create_pipe_instance(&paths.endpoint, true).map_err(|e| {
            if e.kind() == std::io::ErrorKind::PermissionDenied
                || e.kind() == std::io::ErrorKind::AddrInUse
            {
                IpcError::AlreadyRunning(paths.endpoint.clone())
            } else {
                IpcError::Io(e)
            }
        })?;
        Ok(Self {
            pipe_name: paths.endpoint.clone(),
            pending,
        })
    }

    pub async fn accept(&mut self) -> Result<IpcStream, IpcError> {
        self.pending.connect().await?;
        // Create the rollover instance BEFORE returning the connected one so clients
        // never observe ERROR_FILE_NOT_FOUND between accepts.
        let next = create_pipe_instance(&self.pipe_name, false)?;
        let connected = std::mem::replace(&mut self.pending, next);
        Ok(IpcStream::PipeServer(connected))
    }
}

#[cfg(windows)]
fn create_pipe_instance(
    pipe_name: &str,
    first: bool,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeServer> {
    use tokio::net::windows::named_pipe::{PipeMode, ServerOptions};
    let mut opts = ServerOptions::new();
    // RUSTSEC-2023-0001 guard: always call pipe_mode BEFORE reject_remote_clients.
    opts.pipe_mode(PipeMode::Byte);
    opts.reject_remote_clients(true);
    opts.first_pipe_instance(first);

    // Owner-only DACL (`D:(A;;GA;;;OW)`): only the creating local user gets
    // GENERIC_ALL on the pipe object. `reject_remote_clients(true)` blocks
    // remote sessions; the DACL additionally blocks OTHER LOCAL accounts at
    // the kernel level (e.g. another service account probing the endpoint).
    #[allow(unsafe_code)]
    unsafe {
        use std::ffi::c_void;
        use windows_sys::Win32::Foundation::{HLOCAL, LocalFree};
        use windows_sys::Win32::Security::Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
        };
        use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;

        let sddl: Vec<u16> = "D:(A;;GA;;;OW)"
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();
        let mut sd: *mut c_void = std::ptr::null_mut();
        let ok = ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            std::ptr::null_mut(),
        );
        if ok == 0 || sd.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        let attrs = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd,
            bInheritHandle: 0,
        };
        let res = opts.create_with_security_attributes_raw(
            pipe_name,
            &attrs as *const SECURITY_ATTRIBUTES as *mut c_void,
        );
        // The descriptor is copied by the kernel during pipe creation, so the
        // local buffer can be freed regardless of the call outcome.
        let _ = LocalFree(sd as HLOCAL);
        res
    }
}
