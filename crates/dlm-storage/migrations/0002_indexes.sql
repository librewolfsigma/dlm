CREATE INDEX IF NOT EXISTS idx_jobs_state_created ON jobs(state, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_jobs_queue_pos     ON jobs(queue_id, queue_position ASC);
CREATE INDEX IF NOT EXISTS idx_jobs_category      ON jobs(category_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_jobs_updated       ON jobs(updated_at DESC);
