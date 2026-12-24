//! Size-capped rotating log writer (max ~4 MiB total on disk).
//! Never logs Cookie, Authorization, Proxy-Authorization, or IPC session tokens.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing_subscriber::fmt::MakeWriter;

const MAX_LOG_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct RotatingLogWriter {
    inner: Arc<Mutex<WriterState>>,
}

#[derive(Debug)]
struct WriterState {
    path: PathBuf,
    backup_path: PathBuf,
    file: File,
    len: u64,
}

impl RotatingLogWriter {
    pub fn open(path: &Path) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(path)?;
        let len = file.metadata()?.len();
        let backup_path = path.with_extension("log.1");
        Ok(Self {
            inner: Arc::new(Mutex::new(WriterState {
                path: path.to_path_buf(),
                backup_path,
                file,
                len,
            })),
        })
    }
}

pub struct LogGuard(Arc<Mutex<WriterState>>);

impl<'a> MakeWriter<'a> for RotatingLogWriter {
    type Writer = LogGuard;

    fn make_writer(&'a self) -> Self::Writer {
        LogGuard(Arc::clone(&self.inner))
    }
}

impl Write for LogGuard {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let Ok(mut st) = self.0.lock() else {
            return Ok(buf.len());
        };
        if st.len.saturating_add(buf.len() as u64) > MAX_LOG_BYTES {
            let _ = std::fs::rename(&st.path, &st.backup_path);
            let mut opts = OpenOptions::new();
            opts.create(true).write(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            if let Ok(new_file) = opts.open(&st.path) {
                st.file = new_file;
                st.len = 0;
            }
        }
        let written = st.file.write(buf)?;
        st.len = st.len.saturating_add(written as u64);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Ok(mut st) = self.0.lock() {
            return st.file.flush();
        }
        Ok(())
    }
}

pub fn init_logging(log_path: &Path) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    if let Ok(writer) = RotatingLogWriter::open(log_path) {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_target(true)
            .with_writer(writer)
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .try_init();
    }
}
