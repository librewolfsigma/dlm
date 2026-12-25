//! Repository for download jobs (CRUD, filtering, secret wiping, state updates).

use crate::db::{Storage, StorageError};
use dlm_proto::{
    CategoryId, ChecksumAlgo, ErrorCode, HeaderEntry, JobId, JobState, JobSummary, QueueId,
};
use rusqlite::{OptionalExtension, Row, params};

#[derive(Debug, Clone)]
pub struct NewJobRow {
    pub id: JobId,
    pub url: String,
    pub filename: String,
    pub save_dir: String,
    pub part_path: String,
    pub category_id: Option<CategoryId>,
    pub queue_id: Option<QueueId>,
    pub state: JobState,
    pub max_connections: u8,
    pub speed_limit_bps: Option<u64>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub headers: Vec<HeaderEntry>,
    pub tab_url: Option<String>,
    pub description: Option<String>,
    pub checksum_algo: Option<ChecksumAlgo>,
    pub expected_checksum: Option<String>,
    pub mirrors: Vec<String>,
    pub now_unix: i64,
}

#[derive(Debug, Clone)]
pub struct StoredJob {
    pub summary: JobSummary,
    pub part_path: String,
    pub etag: Option<String>,
    pub etag_is_strong: bool,
    pub last_modified: Option<String>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub headers: Vec<HeaderEntry>,
    /// Validated mirror URLs for health-scored failover (Wave 2).
    pub mirrors: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct JobFilter {
    pub state: Option<JobState>,
    pub category_id: Option<CategoryId>,
    pub queue_id: Option<QueueId>,
    pub search: Option<String>,
    pub limit: u32,
    pub offset: u32,
}

const SELECT_JOB_COLS: &str = "
    id, url, final_url, filename, save_dir, part_path, category_id, queue_id,
    state, total_bytes, downloaded_bytes, supports_ranges, etag, etag_is_strong,
    last_modified, mime_type, max_connections, speed_limit_bps, referer, user_agent,
    headers_json, checksum_algo, expected_checksum, actual_checksum,
    error_code, error_detail, created_at, updated_at, completed_at, mirrors_json
";

impl Storage {
    pub fn insert_job(&self, row: &NewJobRow) -> Result<(), StorageError> {
        let headers_json = if row.headers.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&row.headers)?)
        };
        let mirrors_json = serde_json::to_string(&row.mirrors)?;
        let queue_pos: i64 = self.conn().query_row(
            "SELECT COALESCE(MAX(queue_position), 0) + 1 FROM jobs WHERE queue_id IS ?1",
            [row.queue_id.as_ref().map(QueueId::as_str)],
            |r| r.get(0),
        )?;

        self.conn().execute(
            "INSERT INTO jobs (
                id, url, filename, save_dir, part_path, category_id, queue_id, queue_position,
                state, max_connections, speed_limit_bps, referer, user_agent, headers_json,
                tab_url, description, checksum_algo, expected_checksum, created_at, updated_at,
                mirrors_json
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                ?9, ?10, ?11, ?12, ?13, ?14,
                ?15, ?16, ?17, ?18, ?19, ?19, ?20
            )",
            params![
                row.id.to_string(),
                row.url,
                row.filename,
                row.save_dir,
                row.part_path,
                row.category_id.as_ref().map(CategoryId::as_str),
                row.queue_id.as_ref().map(QueueId::as_str),
                queue_pos,
                row.state.as_db_str(),
                i64::from(row.max_connections),
                row.speed_limit_bps
                    .map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
                row.referer,
                row.user_agent,
                headers_json,
                row.tab_url,
                row.description,
                row.checksum_algo.map(ChecksumAlgo::as_db_str),
                row.expected_checksum,
                row.now_unix,
                mirrors_json,
            ],
        )?;
        Ok(())
    }

    pub fn get_job(&self, id: JobId) -> Result<Option<StoredJob>, StorageError> {
        let sql = format!("SELECT {SELECT_JOB_COLS} FROM jobs WHERE id = ?1");
        self.conn()
            .query_row(&sql, [id.to_string()], map_stored_job)
            .optional()
            .map_err(StorageError::from)
    }

    pub fn list_jobs(&self, filter: &JobFilter) -> Result<(Vec<StoredJob>, u64), StorageError> {
        let mut conds: Vec<&str> = Vec::new();
        let mut args: Vec<String> = Vec::new();

        if let Some(st) = filter.state {
            conds.push("state = ?");
            args.push(st.as_db_str().to_owned());
        }
        if let Some(cat) = &filter.category_id {
            conds.push("category_id = ?");
            args.push(cat.as_str().to_owned());
        }
        if let Some(q) = &filter.queue_id {
            conds.push("queue_id = ?");
            args.push(q.as_str().to_owned());
        }
        if let Some(s) = filter
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            // Escape LIKE metacharacters so user input cannot inject `%`/`_`
            // wildcards (and a literal backslash stays a literal).
            let escaped = s
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            conds.push("(filename LIKE ? ESCAPE '\\' OR url LIKE ? ESCAPE '\\')");
            let pat = format!("%{escaped}%");
            args.push(pat.clone());
            args.push(pat);
        }

        let where_clause = if conds.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conds.join(" AND "))
        };

        let count_sql = format!("SELECT COUNT(*) FROM jobs {where_clause}");
        let total: i64 =
            self.conn()
                .query_row(&count_sql, rusqlite::params_from_iter(args.iter()), |r| {
                    r.get(0)
                })?;

        let limit = filter.limit.clamp(1, 5000);
        let list_sql = format!(
            "SELECT {SELECT_JOB_COLS} FROM jobs {where_clause} ORDER BY created_at DESC LIMIT {limit} OFFSET {}",
            filter.offset
        );
        let mut stmt = self.conn().prepare(&list_sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(args.iter()), map_stored_job)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok((rows, total.max(0) as u64))
    }

    /// Counts jobs of a queue that ended in `failed` or `needs_browser_auth`.
    /// The scheduler uses the delta vs. the window baseline to suppress
    /// shutdown/sleep post-actions when a queue finished with errors.
    pub fn failed_or_auth_count_for_queue(&self, queue_id: &str) -> Result<u64, StorageError> {
        let n: i64 = self.conn().query_row(
            "SELECT COUNT(*) FROM jobs WHERE queue_id = ?1 AND state IN ('failed', 'needs_browser_auth')",
            params![queue_id],
            |r| r.get(0),
        )?;
        Ok(n.max(0) as u64)
    }

    /// Flips all queued jobs of a queue to `paused` so work does not start
    /// outside its scheduled window.
    pub fn pause_queued_jobs_for_queue(
        &self,
        queue_id: &str,
        now_unix: i64,
    ) -> Result<u64, StorageError> {
        let n = self.conn().execute(
            "UPDATE jobs SET state = 'paused', updated_at = ?2 WHERE queue_id = ?1 AND state = 'queued'",
            params![queue_id, now_unix],
        )?;
        Ok(n as u64)
    }

    /// Lists ids of in-flight jobs (downloading/probing/verifying) of a queue
    /// so the scheduler can cancel their active handles on window exit.
    pub fn inflight_job_ids_for_queue(&self, queue_id: &str) -> Result<Vec<String>, StorageError> {
        let mut stmt = self.conn().prepare(
            "SELECT id FROM jobs WHERE queue_id = ?1 AND state IN ('downloading', 'probing', 'verifying')",
        )?;
        let ids = stmt
            .query_map(params![queue_id], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ids)
    }

    pub fn update_job_state(
        &self,
        id: JobId,
        state: JobState,
        error_code: Option<ErrorCode>,
        error_detail: Option<&str>,
        wipe_secrets: bool,
        now_unix: i64,
    ) -> Result<(), StorageError> {
        let code_str = error_code
            .and_then(|c| serde_json::to_value(c).ok())
            .and_then(|v| v.as_str().map(ToOwned::to_owned));
        let completed_at = (state == JobState::Completed).then_some(now_unix);

        if wipe_secrets {
            self.conn().execute(
                "UPDATE jobs
                 SET state = ?1, error_code = ?2, error_detail = ?3,
                     headers_json = NULL, referer = NULL,
                     updated_at = ?4, completed_at = COALESCE(?5, completed_at)
                 WHERE id = ?6",
                params![
                    state.as_db_str(),
                    code_str,
                    error_detail,
                    now_unix,
                    completed_at,
                    id.to_string(),
                ],
            )?;
        } else {
            self.conn().execute(
                "UPDATE jobs
                 SET state = ?1, error_code = ?2, error_detail = ?3,
                     updated_at = ?4, completed_at = COALESCE(?5, completed_at)
                 WHERE id = ?6",
                params![
                    state.as_db_str(),
                    code_str,
                    error_detail,
                    now_unix,
                    completed_at,
                    id.to_string(),
                ],
            )?;
        }
        Ok(())
    }

    pub fn mark_job_completed(
        &self,
        id: JobId,
        final_url: &str,
        total_bytes: u64,
        actual_checksum: Option<&str>,
        wipe_secrets: bool,
        now_unix: i64,
    ) -> Result<(), StorageError> {
        let total = i64::try_from(total_bytes).unwrap_or(i64::MAX);
        if wipe_secrets {
            self.conn().execute(
                "UPDATE jobs
                 SET state = 'completed', final_url = ?1, total_bytes = ?2,
                     actual_checksum = ?3, headers_json = NULL, referer = NULL,
                     user_agent = NULL, error_code = NULL, error_detail = NULL,
                     updated_at = ?4, completed_at = ?4
                 WHERE id = ?5",
                params![final_url, total, actual_checksum, now_unix, id.to_string()],
            )?;
        } else {
            self.conn().execute(
                "UPDATE jobs
                 SET state = 'completed', final_url = ?1, total_bytes = ?2,
                     actual_checksum = ?3, error_code = NULL, error_detail = NULL,
                     updated_at = ?4, completed_at = ?4
                 WHERE id = ?5",
                params![final_url, total, actual_checksum, now_unix, id.to_string()],
            )?;
        }
        Ok(())
    }

    pub fn update_job_auth(
        &self,
        id: JobId,
        new_url: &str,
        referer: Option<&str>,
        user_agent: Option<&str>,
        headers: &[HeaderEntry],
        now_unix: i64,
    ) -> Result<(), StorageError> {
        let headers_json = if headers.is_empty() {
            None
        } else {
            Some(serde_json::to_string(headers)?)
        };
        self.conn().execute(
            "UPDATE jobs
             SET final_url = ?1, referer = ?2, user_agent = ?3, headers_json = ?4,
                 error_code = NULL, error_detail = NULL, updated_at = ?5
             WHERE id = ?6",
            params![
                new_url,
                referer,
                user_agent,
                headers_json,
                now_unix,
                id.to_string()
            ],
        )?;
        Ok(())
    }

    pub fn delete_job(&self, id: JobId) -> Result<Option<StoredJob>, StorageError> {
        let existing = self.get_job(id)?;
        if existing.is_some() {
            self.conn()
                .execute("DELETE FROM jobs WHERE id = ?1", [id.to_string()])?;
        }
        Ok(existing)
    }

    pub fn delete_completed(&self) -> Result<Vec<StoredJob>, StorageError> {
        let sql = format!("SELECT {SELECT_JOB_COLS} FROM jobs WHERE state = 'completed'");
        let mut stmt = self.conn().prepare(&sql)?;
        let items = stmt
            .query_map([], map_stored_job)?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        self.conn()
            .execute("DELETE FROM jobs WHERE state = 'completed'", [])?;
        Ok(items)
    }
}

fn map_stored_job(r: &Row<'_>) -> rusqlite::Result<StoredJob> {
    let id_s: String = r.get(0)?;
    let id = JobId::parse(&id_s).unwrap_or_default();
    let state_s: String = r.get(8)?;
    let state = JobState::from_db_str(&state_s).unwrap_or(JobState::Failed);
    let cat_s: Option<String> = r.get(6)?;
    let q_s: Option<String> = r.get(7)?;
    let headers_json: Option<String> = r.get(20)?;
    let headers: Vec<HeaderEntry> = headers_json
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    let mirrors_json: Option<String> = r.get(29)?;
    let mirrors: Vec<String> = mirrors_json
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    let algo_s: Option<String> = r.get(21)?;
    let err_code_s: Option<String> = r.get(24)?;
    let error_code: Option<ErrorCode> = err_code_s
        .as_deref()
        .and_then(|s| serde_json::from_value(serde_json::Value::String(s.to_owned())).ok());

    let summary = JobSummary {
        id,
        url: r.get(1)?,
        final_url: r.get(2)?,
        filename: r.get(3)?,
        save_dir: r.get(4)?,
        category_id: cat_s.and_then(|s| CategoryId::new(s).ok()),
        queue_id: q_s.and_then(|s| QueueId::new(s).ok()),
        state,
        total_bytes: r.get::<_, Option<i64>>(9)?.map(|v| v.max(0) as u64),
        downloaded_bytes: r.get::<_, i64>(10)?.max(0) as u64,
        supports_ranges: r.get::<_, i64>(11)? != 0,
        max_connections: r.get::<_, i64>(16)?.clamp(1, 32) as u8,
        speed_limit_bps: r.get::<_, Option<i64>>(17)?.map(|v| v.max(0) as u64),
        speed_bps: 0,
        eta_seconds: None,
        active_connections: 0,
        mime_type: r.get(15)?,
        checksum_algo: algo_s.as_deref().and_then(ChecksumAlgo::from_db_str),
        expected_checksum: r.get(22)?,
        actual_checksum: r.get(23)?,
        error_code,
        error_detail: r.get(25)?,
        created_at: r.get(26)?,
        updated_at: r.get(27)?,
        completed_at: r.get(28)?,
    };

    Ok(StoredJob {
        summary,
        part_path: r.get(5)?,
        etag: r.get(12)?,
        etag_is_strong: r.get::<_, i64>(13)? != 0,
        last_modified: r.get(14)?,
        referer: r.get(18)?,
        user_agent: r.get(19)?,
        headers,
        mirrors,
    })
}
