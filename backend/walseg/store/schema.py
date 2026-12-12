"""建表语句。"""

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS operators (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    login TEXT NOT NULL UNIQUE,
    display_name TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'loader',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    token TEXT PRIMARY KEY,
    operator_id INTEGER NOT NULL,
    expires_at TEXT NOT NULL,
    FOREIGN KEY(operator_id) REFERENCES operators(id)
);

CREATE TABLE IF NOT EXISTS segment_volumes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    vol_key TEXT NOT NULL UNIQUE,
    shard_id INTEGER NOT NULL,
    quota_pages INTEGER NOT NULL,
    used_pages INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'open',
    note TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS segment_files (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    volume_id INTEGER NOT NULL,
    seg_no INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    path_label TEXT NOT NULL,
    byte_size INTEGER NOT NULL DEFAULT 0,
    page_count INTEGER NOT NULL DEFAULT 0,
    formal_status TEXT NOT NULL DEFAULT 'draft',
    FOREIGN KEY(volume_id) REFERENCES segment_volumes(id),
    UNIQUE(volume_id, seg_no)
);

CREATE TABLE IF NOT EXISTS ingest_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_key TEXT NOT NULL UNIQUE,
    operator_id INTEGER NOT NULL,
    volume_id INTEGER NOT NULL,
    source_name TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued',
    good_pages INTEGER NOT NULL DEFAULT 0,
    bad_pages INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    finished_at TEXT,
    FOREIGN KEY(operator_id) REFERENCES operators(id),
    FOREIGN KEY(volume_id) REFERENCES segment_volumes(id)
);

CREATE TABLE IF NOT EXISTS ingest_page_rows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    page_index INTEGER NOT NULL,
    lsn INTEGER,
    verdict TEXT NOT NULL,
    error_code TEXT,
    preview_json TEXT NOT NULL DEFAULT '[]',
    FOREIGN KEY(job_id) REFERENCES ingest_jobs(id)
);

CREATE TABLE IF NOT EXISTS journal_entries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    volume_id INTEGER NOT NULL,
    seg_no INTEGER NOT NULL,
    lsn INTEGER NOT NULL,
    action TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    FOREIGN KEY(volume_id) REFERENCES segment_volumes(id)
);

CREATE TABLE IF NOT EXISTS quarantine_rows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    volume_id INTEGER NOT NULL,
    page_index INTEGER NOT NULL,
    error_code TEXT NOT NULL,
    raw_hex TEXT NOT NULL,
    created_at TEXT NOT NULL,
    job_id INTEGER,
    source_name TEXT NOT NULL DEFAULT '',
    page_epoch INTEGER,
    page_lsn INTEGER,
    dispute_state TEXT NOT NULL DEFAULT 'pending',
    retry_epoch INTEGER,
    segment_id INTEGER,
    resolved_at TEXT,
    FOREIGN KEY(volume_id) REFERENCES segment_volumes(id)
);

-- 每个卷只允许一条口径记录。locked=1 后 policy 不可改口。
CREATE TABLE IF NOT EXISTS volume_clock (
    volume_id INTEGER PRIMARY KEY,
    policy TEXT NOT NULL DEFAULT 'hold_quarantine',
    locked INTEGER NOT NULL DEFAULT 0,
    epoch_high_water INTEGER,
    seg_no_high_water INTEGER,
    updated_at TEXT NOT NULL,
    FOREIGN KEY(volume_id) REFERENCES segment_volumes(id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_quarantine_pending
    ON quarantine_rows(volume_id, page_index, page_epoch, error_code)
    WHERE dispute_state = 'pending';
"""

# 旧库增量迁移：(表, 列, 列定义)。只加列，不改既有列语义。
COLUMN_MIGRATIONS: list[tuple[str, str, str]] = [
    ("quarantine_rows", "job_id", "INTEGER"),
    ("quarantine_rows", "source_name", "TEXT NOT NULL DEFAULT ''"),
    ("quarantine_rows", "page_epoch", "INTEGER"),
    ("quarantine_rows", "page_lsn", "INTEGER"),
    ("quarantine_rows", "dispute_state", "TEXT NOT NULL DEFAULT 'pending'"),
    ("quarantine_rows", "retry_epoch", "INTEGER"),
    ("quarantine_rows", "segment_id", "INTEGER"),
    ("quarantine_rows", "resolved_at", "TEXT"),
]
