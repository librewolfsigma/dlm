//! Persisted per-host connection caps learned from 429/503 responses.

use crate::db::{Storage, StorageError};
use rusqlite::{OptionalExtension, params};

/// A persisted host cap row (for the host-rules editor).
#[derive(Debug, Clone)]
pub struct HostRuleRow {
    pub host: String,
    pub max_connections: u8,
    pub last_429_at: Option<i64>,
}

impl Storage {
    pub fn get_host_cap(&self, host: &str) -> Result<Option<u8>, StorageError> {
        let val: Option<i64> = self
            .conn()
            .query_row(
                "SELECT max_connections FROM host_rules WHERE host = ?1",
                [host.to_ascii_lowercase()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(val.map(|v| v.clamp(1, 32) as u8))
    }

    pub fn upsert_host_cap(
        &self,
        host: &str,
        max_connections: u8,
        last_429_at: Option<i64>,
    ) -> Result<(), StorageError> {
        self.conn().execute(
            "INSERT INTO host_rules (host, max_connections, last_429_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(host) DO UPDATE SET
                 max_connections = excluded.max_connections,
                 last_429_at = COALESCE(excluded.last_429_at, host_rules.last_429_at)",
            params![
                host.to_ascii_lowercase(),
                i64::from(max_connections.clamp(1, 32)),
                last_429_at
            ],
        )?;
        Ok(())
    }

    pub fn list_host_rules(&self) -> Result<Vec<HostRuleRow>, StorageError> {
        let mut stmt = self.conn().prepare(
            "SELECT host, max_connections, last_429_at FROM host_rules ORDER BY host ASC",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok(HostRuleRow {
                    host: r.get(0)?,
                    max_connections: r.get::<_, i64>(1)?.clamp(1, 32) as u8,
                    last_429_at: r.get(2)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn delete_host_rule(&self, host: &str) -> Result<bool, StorageError> {
        let n = self.conn().execute(
            "DELETE FROM host_rules WHERE host = ?1",
            [host.to_ascii_lowercase()],
        )?;
        Ok(n > 0)
    }
}
