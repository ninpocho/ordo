use std::path::Path;

use rusqlite::Connection;

const MIGRATION_V1: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

CREATE TABLE IF NOT EXISTS runners (
    node_id TEXT PRIMARY KEY,
    boot_id TEXT NOT NULL,
    profile INTEGER NOT NULL,
    capabilities_json TEXT NOT NULL,
    max_concurrency INTEGER NOT NULL,
    available_slots INTEGER NOT NULL,
    version TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    last_heartbeat_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mandates (
    mandate_id TEXT PRIMARY KEY,
    stage INTEGER NOT NULL,
    spec_type TEXT NOT NULL,
    mandate_bytes BLOB NOT NULL,
    required_capabilities_json TEXT NOT NULL,
    status INTEGER NOT NULL,
    outcome INTEGER,
    summary TEXT,
    output_artifacts_json TEXT NOT NULL DEFAULT '[]',
    evidence_anchors_json TEXT NOT NULL DEFAULT '[]',
    usage_json TEXT,
    error_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT,
    deadline_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_mandates_status_created ON mandates (status, created_at);

CREATE TABLE IF NOT EXISTS leases (
    lease_id TEXT PRIMARY KEY,
    mandate_id TEXT NOT NULL REFERENCES mandates(mandate_id),
    node_id TEXT NOT NULL,
    boot_id TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    aborted INTEGER NOT NULL DEFAULT 0,
    settled_at TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_leases_active ON leases (node_id, boot_id, settled_at);
CREATE INDEX IF NOT EXISTS idx_leases_mandate ON leases (mandate_id, settled_at);

CREATE TABLE IF NOT EXISTS mandate_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    mandate_id TEXT NOT NULL REFERENCES mandates(mandate_id),
    lease_id TEXT NOT NULL,
    kind INTEGER NOT NULL,
    message TEXT NOT NULL,
    evidence_anchors_json TEXT NOT NULL DEFAULT '[]',
    partial_usage_json TEXT,
    emitted_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mandate_events_mandate_seq ON mandate_events (mandate_id, seq);

CREATE TABLE IF NOT EXISTS spool_blobs (
    spool_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    purpose INTEGER NOT NULL,
    source_mandate_id TEXT,
    source_watch_id TEXT,
    local_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    fingerprint_algo INTEGER NOT NULL,
    fingerprint_value TEXT NOT NULL,
    mime_type TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    expires_at TEXT
);

CREATE TABLE IF NOT EXISTS triage_items (
    triage_id TEXT PRIMARY KEY,
    mandate_id TEXT,
    watch_id TEXT,
    kind INTEGER NOT NULL,
    status INTEGER NOT NULL,
    resolution_action INTEGER,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    score REAL,
    trust_level INTEGER NOT NULL,
    artifacts_json TEXT NOT NULL DEFAULT '[]',
    evidence_anchors_json TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    resolved_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_triage_status_created ON triage_items (status, created_at);

CREATE TABLE IF NOT EXISTS digests (
    digest_id TEXT PRIMARY KEY,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    callbacks_expire_at TEXT NOT NULL,
    generated_at TEXT NOT NULL,
    payload_bytes BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS email_callbacks (
    digest_id TEXT NOT NULL REFERENCES digests(digest_id),
    reply_code TEXT NOT NULL,
    triage_id TEXT NOT NULL REFERENCES triage_items(triage_id),
    allowed_actions_json TEXT NOT NULL,
    PRIMARY KEY (digest_id, reply_code)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    response_bytes BLOB NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (scope, idempotency_key)
);

CREATE TABLE IF NOT EXISTS watch_rules (
    watch_id TEXT PRIMARY KEY,
    rule_bytes BLOB NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oco_budget_daily (
    window_date_utc TEXT PRIMARY KEY,
    cost_cap_usd REAL NOT NULL DEFAULT 10.0,
    cost_spent_usd REAL NOT NULL DEFAULT 0.0,
    noise_cap_items INTEGER NOT NULL DEFAULT 50,
    noise_emitted_items INTEGER NOT NULL DEFAULT 0,
    task_cap INTEGER,
    tasks_started INTEGER NOT NULL DEFAULT 0,
    wall_cap_seconds INTEGER,
    wall_spent_seconds INTEGER NOT NULL DEFAULT 0,
    quota_snapshots_json TEXT NOT NULL DEFAULT '[]',
    circuit_breaker_tripped INTEGER NOT NULL DEFAULT 0
);
"#;

pub fn open_and_migrate(path: &Path) -> rusqlite::Result<Connection> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _ = std::fs::create_dir_all(parent);
    }
    let conn = Connection::open(path)?;
    conn.execute_batch(MIGRATION_V1)?;
    Ok(conn)
}
