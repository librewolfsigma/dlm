//! Non-blocking async wrapper around `dlm_storage::Storage` using `spawn_blocking`.

use dlm_storage::{Storage, StorageError};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub struct AsyncDb {
    inner: Arc<Mutex<Storage>>,
}

impl AsyncDb {
    pub fn open(path: &Path) -> Result<Self, StorageError> {
        let storage = Storage::open(path)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(storage)),
        })
    }

    pub async fn call<T, F>(&self, f: F) -> Result<T, StorageError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Storage) -> Result<T, StorageError> + Send + 'static,
    {
        let db = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let mut guard = db
                .lock()
                .map_err(|_| StorageError::Corrupt("database mutex poisoned".to_owned()))?;
            f(&mut guard)
        })
        .await
        .map_err(|e| StorageError::Corrupt(format!("db blocking task failed: {e}")))?
    }
}
