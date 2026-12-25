//! Atomic full-partition checkpoint persistence (called ONLY after `file.sync_data()`).

use crate::db::{Storage, StorageError};
use dlm_proto::{JobId, SegmentSnapshot};
use rusqlite::{TransactionBehavior, params};

#[derive(Debug, Clone)]
pub struct CheckpointMeta<'a> {
    pub final_url: &'a str,
    pub total_bytes: Option<u64>,
    pub supports_ranges: bool,
    pub etag: Option<&'a str>,
    pub etag_is_strong: bool,
    pub last_modified: Option<&'a str>,
    pub mime_type: Option<&'a str>,
    pub segments: &'a [SegmentSnapshot],
    pub now_unix: i64,
}

impl Storage {
    pub fn commit_checkpoint(
        &mut self,
        job_id: JobId,
        meta: &CheckpointMeta<'_>,
    ) -> Result<(), StorageError> {
        let downloaded: u64 = meta
            .segments
            .iter()
            .map(|s| s.flushed_byte.saturating_sub(s.start_byte))
            .sum();

        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id_str = job_id.to_string();

        tx.execute(
            "UPDATE jobs
             SET final_url = ?1,
                 total_bytes = COALESCE(?2, total_bytes),
                 downloaded_bytes = ?3,
                 supports_ranges = ?4,
                 etag = COALESCE(?5, etag),
                 etag_is_strong = ?6,
                 last_modified = COALESCE(?7, last_modified),
                 mime_type = COALESCE(?8, mime_type),
                 updated_at = ?9
             WHERE id = ?10",
            params![
                meta.final_url,
                meta.total_bytes.map(u64_to_i64),
                u64_to_i64(downloaded),
                i64::from(meta.supports_ranges),
                meta.etag,
                i64::from(meta.etag_is_strong),
                meta.last_modified,
                meta.mime_type,
                meta.now_unix,
                id_str,
            ],
        )?;

        tx.execute("DELETE FROM segments WHERE job_id = ?1", [&id_str])?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO segments (job_id, segment_index, start_byte, end_byte, flushed_byte)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for seg in meta.segments {
                stmt.execute(params![
                    &id_str,
                    i64::from(seg.index),
                    u64_to_i64(seg.start_byte),
                    seg.end_byte.map(u64_to_i64),
                    u64_to_i64(seg.flushed_byte),
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn load_segments(&self, job_id: JobId) -> Result<Vec<SegmentSnapshot>, StorageError> {
        let mut stmt = self.conn().prepare(
            "SELECT segment_index, start_byte, end_byte, flushed_byte
             FROM segments WHERE job_id = ?1 ORDER BY start_byte ASC",
        )?;
        let rows = stmt
            .query_map([job_id.to_string()], |r| {
                Ok(SegmentSnapshot {
                    index: r.get::<_, i64>(0)?.max(0) as u32,
                    start_byte: r.get::<_, i64>(1)?.max(0) as u64,
                    end_byte: r.get::<_, Option<i64>>(2)?.map(|v| v.max(0) as u64),
                    flushed_byte: r.get::<_, i64>(3)?.max(0) as u64,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

/// Loss-free `u64` -> `i64` SQLite binding (clamps instead of wrapping).
fn u64_to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}
