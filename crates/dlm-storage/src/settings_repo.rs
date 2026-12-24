//! Typed `AppSettings` JSON document persisted in the `settings` table.

use crate::db::{Storage, StorageError};
use dlm_proto::AppSettings;
use rusqlite::{OptionalExtension, params};

const APP_SETTINGS_KEY: &str = "app_settings";

impl Storage {
    pub fn load_settings(&self) -> Result<AppSettings, StorageError> {
        let raw: Option<String> = self
            .conn()
            .query_row(
                "SELECT value_json FROM settings WHERE key = ?1",
                [APP_SETTINGS_KEY],
                |r| r.get(0),
            )
            .optional()?;
        let mut s = match raw {
            Some(json) => serde_json::from_str(&json)?,
            None => AppSettings::default(),
        };
        s.sanitize();
        Ok(s)
    }

    pub fn save_settings(&self, settings: &AppSettings, now_unix: i64) -> Result<(), StorageError> {
        let mut clean = settings.clone();
        clean.sanitize();
        let json = serde_json::to_string(&clean)?;
        self.conn().execute(
            "INSERT INTO settings (key, value_json, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
            params![APP_SETTINGS_KEY, json, now_unix],
        )?;
        Ok(())
    }
}
