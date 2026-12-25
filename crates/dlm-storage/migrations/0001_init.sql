CREATE TABLE IF NOT EXISTS schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS categories (
    id          TEXT PRIMARY KEY,
    name_key    TEXT NOT NULL,
    extensions  TEXT NOT NULL, -- JSON array of lowercase extensions without leading dot
    default_dir TEXT NOT NULL,
    sort_order  INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS queues (
    id             TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    max_concurrent INTEGER NOT NULL DEFAULT 2 CHECK (max_concurrent BETWEEN 1 AND 32),
    start_time     TEXT,       -- optional HH:MM local time
    stop_time      TEXT,       -- optional HH:MM local time
    post_action    TEXT NOT NULL DEFAULT 'none' CHECK (post_action IN ('none','exit','sleep','hibernate','shutdown')),
    is_running     INTEGER NOT NULL DEFAULT 0 CHECK (is_running IN (0,1))
);

CREATE TABLE IF NOT EXISTS jobs (
    id                TEXT PRIMARY KEY,
    url               TEXT NOT NULL,
    final_url         TEXT,
    filename          TEXT NOT NULL,
    save_dir          TEXT NOT NULL,
    part_path         TEXT NOT NULL,
    category_id       TEXT REFERENCES categories(id) ON DELETE SET NULL,
    queue_id          TEXT REFERENCES queues(id) ON DELETE SET NULL,
    queue_position    INTEGER NOT NULL DEFAULT 0,
    state             TEXT NOT NULL CHECK (state IN (
                          'queued','probing','downloading','paused',
                          'verifying','completed','failed','needs_browser_auth','cancelled'
                      )),
    total_bytes       INTEGER,
    downloaded_bytes  INTEGER NOT NULL DEFAULT 0,
    supports_ranges   INTEGER NOT NULL DEFAULT 0 CHECK (supports_ranges IN (0,1)),
    etag              TEXT,
    etag_is_strong    INTEGER NOT NULL DEFAULT 0 CHECK (etag_is_strong IN (0,1)),
    last_modified     TEXT,
    mime_type         TEXT,
    max_connections   INTEGER NOT NULL DEFAULT 8 CHECK (max_connections BETWEEN 1 AND 32),
    speed_limit_bps   INTEGER,
    referer           TEXT,
    user_agent        TEXT,
    -- Sensitive headers live ONLY until job reaches completed/cancelled unless user opts out.
    headers_json      TEXT,
    tab_url           TEXT,
    description       TEXT,
    checksum_algo     TEXT CHECK (checksum_algo IN ('sha256','md5')),
    expected_checksum TEXT,
    actual_checksum   TEXT,
    error_code        TEXT,
    error_detail      TEXT,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL,
    completed_at      INTEGER
);

CREATE TABLE IF NOT EXISTS segments (
    job_id        TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    segment_index INTEGER NOT NULL,
    start_byte    INTEGER NOT NULL,
    end_byte      INTEGER, -- NULL only for unknown-size single-stream downloads
    flushed_byte  INTEGER NOT NULL,
    PRIMARY KEY (job_id, segment_index),
    CHECK (start_byte >= 0),
    CHECK (end_byte IS NULL OR end_byte >= start_byte),
    CHECK (flushed_byte >= start_byte AND (end_byte IS NULL OR flushed_byte <= end_byte))
);

CREATE TABLE IF NOT EXISTS host_rules (
    host            TEXT PRIMARY KEY,
    max_connections INTEGER NOT NULL CHECK (max_connections BETWEEN 1 AND 32),
    min_delay_ms    INTEGER NOT NULL DEFAULT 0,
    last_429_at     INTEGER,
    notes           TEXT
);

CREATE TABLE IF NOT EXISTS settings (
    key        TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

INSERT OR IGNORE INTO queues (id, name, max_concurrent)
VALUES ('q_main', 'Main Queue', 3);

INSERT OR IGNORE INTO categories (id, name_key, extensions, default_dir, sort_order) VALUES
    ('cat_compressed', 'category.compressed', '["zip","rar","7z","tar","gz","bz2","xz","zst","tar.gz","tar.bz2","tar.xz","tar.zst"]', '', 1),
    ('cat_documents',  'category.documents',  '["pdf","doc","docx","xls","xlsx","ppt","pptx","txt","epub","djvu"]', '', 2),
    ('cat_music',      'category.music',      '["mp3","flac","wav","ogg","m4a","aac","opus"]', '', 3),
    ('cat_programs',   'category.programs',   '["exe","msi","dmg","pkg","deb","rpm","appimage","apk","iso"]', '', 4),
    ('cat_video',      'category.video',      '["mp4","mkv","webm","avi","mov","wmv","flv","m4v"]', '', 5),
    ('cat_images',     'category.images',     '["png","jpg","jpeg","webp","gif","svg","bmp","tiff","avif"]', '', 6);
