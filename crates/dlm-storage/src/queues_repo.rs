//! Queue management repository.

use crate::db::{Storage, StorageError};
use dlm_proto::{PostAction, QueueId};
use rusqlite::params;

#[derive(Debug, Clone)]
pub struct QueueRow {
    pub id: QueueId,
    pub name: String,
    pub max_concurrent: u8,
    pub start_time: Option<String>,
    pub stop_time: Option<String>,
    pub post_action: PostAction,
    pub is_running: bool,
}

impl Storage {
    pub fn list_queues(&self) -> Result<Vec<QueueRow>, StorageError> {
        let mut stmt = self.conn().prepare(
            "SELECT id, name, max_concurrent, start_time, stop_time, post_action, is_running
             FROM queues ORDER BY id ASC",
        )?;
        let rows = stmt
            .query_map([], |r| {
                let id_s: String = r.get(0)?;
                let pa_s: String = r.get(5)?;
                Ok(QueueRow {
                    id: QueueId::new(id_s).unwrap_or_else(|_| QueueId::main()),
                    name: r.get(1)?,
                    max_concurrent: r.get::<_, i64>(2)?.clamp(1, 32) as u8,
                    start_time: r.get(3)?,
                    stop_time: r.get(4)?,
                    post_action: PostAction::from_db_str(&pa_s).unwrap_or(PostAction::None),
                    is_running: r.get::<_, i64>(6)? != 0,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn set_queue_running(&self, id: &QueueId, running: bool) -> Result<(), StorageError> {
        self.conn().execute(
            "UPDATE queues SET is_running = ?1 WHERE id = ?2",
            params![i64::from(running), id.as_str()],
        )?;
        Ok(())
    }

    pub fn update_queue(
        &self,
        id: &QueueId,
        name: Option<&str>,
        max_concurrent: u8,
        start_time: Option<&str>,
        stop_time: Option<&str>,
        post_action: PostAction,
    ) -> Result<(), StorageError> {
        self.conn().execute(
            "UPDATE queues
             SET name = COALESCE(?1, name),
                 max_concurrent = ?2,
                 start_time = ?3,
                 stop_time = ?4,
                 post_action = ?5
             WHERE id = ?6",
            params![
                name,
                i64::from(max_concurrent.clamp(1, 32)),
                start_time,
                stop_time,
                post_action.as_db_str(),
                id.as_str(),
            ],
        )?;
        Ok(())
    }

    pub fn active_count_for_queue(&self, id: &QueueId) -> Result<u64, StorageError> {
        let n: i64 = self.conn().query_row(
            "SELECT COUNT(*) FROM jobs WHERE queue_id = ?1 AND state IN ('probing','downloading','verifying')",
            [id.as_str()],
            |r| r.get(0),
        )?;
        Ok(n.max(0) as u64)
    }

    pub fn queued_count_for_queue(&self, id: &QueueId) -> Result<u64, StorageError> {
        let n: i64 = self.conn().query_row(
            "SELECT COUNT(*) FROM jobs WHERE queue_id = ?1 AND state = 'queued'",
            [id.as_str()],
            |r| r.get(0),
        )?;
        Ok(n.max(0) as u64)
    }
}
