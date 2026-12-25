package sqlite

import (
	"database/sql"
	"fmt"
	"sync"
)

// The control database's schema lived in a SQLite file committed to the
// repository, and nothing in the program created it. A fresh checkout or a
// fresh deployment could not start at all unless somebody copied that file
// into place — and the committed copy carried whatever had accumulated in it,
// including an account called "admin" whose password was in the repository
// with it.

const schema = `
CREATE TABLE IF NOT EXISTS config_global (
    id                                INTEGER PRIMARY KEY,
    enable_table_row_count_monitoring INTEGER NOT NULL DEFAULT 0,
    log_level                         TEXT    NOT NULL DEFAULT 'info',
    monitor_interval                  INTEGER DEFAULT 60,
    slackWebhookURL                   TEXT,
    slackChannel                      TEXT,
    -- Everything below was a constant in the code or an environment variable,
    -- which meant a rebuild or a redeploy to change. Zero means "use the
    -- built-in default", so a database from before these columns behaves as it
    -- did.
    verify_interval_seconds           INTEGER NOT NULL DEFAULT 0,
    verify_repair                     INTEGER NOT NULL DEFAULT 0,
    lag_alert_seconds                 INTEGER NOT NULL DEFAULT 0,
    batch_max_events                  INTEGER NOT NULL DEFAULT 0,
    batch_max_bytes                   INTEGER NOT NULL DEFAULT 0,
    mongo_no_transaction              INTEGER NOT NULL DEFAULT 0,
    -- What a running task holds and how long it waits. Zero is the built-in
    -- default here too.
    queue_max_events                  INTEGER NOT NULL DEFAULT 0,
    queue_max_bytes                   INTEGER NOT NULL DEFAULT 0,
    snapshot_queue_max_events         INTEGER NOT NULL DEFAULT 0,
    flush_interval_ms                 INTEGER NOT NULL DEFAULT 0,
    copy_batch_rows                   INTEGER NOT NULL DEFAULT 0,
    mongo_stream_await_ms             INTEGER NOT NULL DEFAULT 0,
    mongo_whole_documents             INTEGER NOT NULL DEFAULT 0,
    recopy_on_unusable_position       INTEGER NOT NULL DEFAULT 1,
    redis_buffer_max_bytes            INTEGER NOT NULL DEFAULT 0,
    row_count_interval_seconds        INTEGER NOT NULL DEFAULT 3600,
    daily_report_enabled              INTEGER NOT NULL DEFAULT 1,
    -- A time of day in Japan.
    daily_report_time                 TEXT    NOT NULL DEFAULT '00:05',
    backup_report_enabled             INTEGER NOT NULL DEFAULT 0,
    backup_report_time                TEXT    NOT NULL DEFAULT '07:00',
    -- The last report time that was dealt with, in UTC. It keeps a restart from
    -- sending a report twice.
    backup_report_last                DATETIME,
    -- Until when a process has the next report to itself, in UTC. It ends by
    -- itself, so that a process that goes away does not take the report with it.
    backup_report_claimed_until       DATETIME,
    -- Since when every run is in backup_runs, in UTC.
    backup_runs_since                 DATETIME
);

CREATE TABLE IF NOT EXISTS sync_tasks (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    enable           INTEGER NOT NULL DEFAULT 1,
    last_update_time DATETIME,
    last_run_time    DATETIME,
    config_json      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS backup_tasks (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    enable           INTEGER NOT NULL DEFAULT 1,
    last_update_time DATETIME,
    last_backup_time DATETIME,
    next_backup_time DATETIME,
    config_json      TEXT NOT NULL,
    last_run_time    DATETIME,
    last_run_status  TEXT,
    last_run_message TEXT
);

-- Every run of every job. backup_tasks holds only the last one, which says
-- nothing about a job that runs more than once a day.
CREATE TABLE IF NOT EXISTS backup_runs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    backup_id   INTEGER NOT NULL,
    started_at  DATETIME NOT NULL,
    finished_at DATETIME,
    status      TEXT NOT NULL,
    message     TEXT,
    files       INTEGER NOT NULL DEFAULT 0,
    bytes       INTEGER NOT NULL DEFAULT 0,
    -- A JSON array of {"table", "rows"}, for the tables whose rows were counted.
    table_rows  TEXT
);

CREATE TABLE IF NOT EXISTS users (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    username   TEXT NOT NULL UNIQUE,
    password   TEXT NOT NULL,
    name       TEXT NOT NULL,
    avatar     TEXT,
    userId     TEXT,
    email      TEXT,
    access     TEXT NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    status     TEXT DEFAULT 'active',
    session_version INTEGER NOT NULL DEFAULT 0,
    activation_pending INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS revoked_tokens (
 token TEXT PRIMARY KEY,
 expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS auth_configs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    provider    TEXT NOT NULL UNIQUE,
    config_json TEXT NOT NULL,
    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
    enabled     BOOLEAN DEFAULT false
);

CREATE TABLE IF NOT EXISTS changestream_statistics (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id         INTEGER NOT NULL,
    collection_name VARCHAR(255) NOT NULL,
    received        INTEGER DEFAULT 0,
    executed        INTEGER DEFAULT 0,
    pending         INTEGER DEFAULT 0,
    errors          INTEGER DEFAULT 0,
    inserted        INTEGER DEFAULT 0,
    updated         INTEGER DEFAULT 0,
    deleted         INTEGER DEFAULT 0,
    last_updated    TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(task_id, collection_name)
);

CREATE TABLE IF NOT EXISTS audit_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    at          DATETIME DEFAULT CURRENT_TIMESTAMP,
    username    TEXT,
    access      TEXT,
    method      TEXT NOT NULL,
    path        TEXT NOT NULL,
    status      INTEGER,
    remote_addr TEXT
);

-- One operator decision to let one refused schema change past, used once.
-- A task stopped by a DROP COLUMN had no way back that did not either copy
-- everything again or skip every transaction around it.
CREATE TABLE IF NOT EXISTS ddl_acknowledgements (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    INTEGER NOT NULL,
    digest     TEXT NOT NULL,
    statement  TEXT NOT NULL,
    created_by TEXT,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    used_at    DATETIME
);

CREATE INDEX IF NOT EXISTS idx_last_updated ON changestream_statistics(last_updated);
CREATE INDEX IF NOT EXISTS idx_ddl_ack_outstanding ON ddl_acknowledgements(task_id, digest, used_at);
CREATE INDEX IF NOT EXISTS idx_audit_log_at ON audit_log(at);
CREATE INDEX IF NOT EXISTS idx_backup_runs_started ON backup_runs(started_at);
`

// ensured records the database files this process has already applied the
// schema to. Once per file, not once per open.
var ensured sync.Map

// applySchema creates whatever the control database is missing, the first time
// this process opens a given file. The single row of config_global is part of
// the schema rather than data: the loader reads id = 1, and a database without
// it cannot be started.
func applySchema(db *sql.DB, path string) error {
	if _, done := ensured.Load(path); done {
		return nil
	}

	if err := createSchema(db); err != nil {
		return err
	}
	ensured.Store(path, true)
	return nil
}

func createSchema(db *sql.DB) error {
	if _, err := db.Exec(schema); err != nil {
		return fmt.Errorf("create the control database schema: %w", err)
	}

	if _, err := db.Exec(`
INSERT INTO config_global (id, enable_table_row_count_monitoring, log_level, monitor_interval)
SELECT 1, 0, 'info', 60
WHERE NOT EXISTS (SELECT 1 FROM config_global WHERE id = 1)`); err != nil {
		return fmt.Errorf("seed the global configuration: %w", err)
	}

	if err := addColumns(db); err != nil {
		return err
	}
	// The first version to write backup_runs is the first to get here. What ran
	// before then is not in it, and must not be taken for a run that was missed.
	if _, err := db.Exec(`UPDATE config_global SET backup_runs_since = datetime('now')
WHERE backup_runs_since IS NULL`); err != nil {
		return fmt.Errorf("record the start of the backup history: %w", err)
	}
	return migrateBackupCredentials(db)
}

// addedColumns are columns added to a table that already existed in databases
// created by an earlier version. CREATE TABLE IF NOT EXISTS does nothing to a
// table that is there, so a database from before these columns were introduced
// would otherwise never gain them.
var addedColumns = []struct{ table, column, definition string }{
	{"users", "session_version", "INTEGER NOT NULL DEFAULT 0"},
	{"users", "activation_pending", "INTEGER NOT NULL DEFAULT 0"},
	{"backup_tasks", "last_run_time", "DATETIME"},
	{"backup_tasks", "last_run_status", "TEXT"},
	{"backup_tasks", "last_run_message", "TEXT"},
	// The settings that used to be constants or environment variables. Zero is
	// "use the built-in default", so adding them to an existing database
	// changes nothing until somebody sets one.
	{"config_global", "verify_interval_seconds", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "verify_repair", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "lag_alert_seconds", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "batch_max_events", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "batch_max_bytes", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "mongo_no_transaction", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "queue_max_events", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "queue_max_bytes", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "snapshot_queue_max_events", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "flush_interval_ms", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "copy_batch_rows", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "mongo_stream_await_ms", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "mongo_whole_documents", "INTEGER NOT NULL DEFAULT 0"},
	// On unless turned off, so an existing database gets it on as well: a
	// column added with a default fills every row with it.
	{"config_global", "recopy_on_unusable_position", "INTEGER NOT NULL DEFAULT 1"},
	{"config_global", "redis_buffer_max_bytes", "INTEGER NOT NULL DEFAULT 0"},
	// An hour by default, and an hour for a database that predates the column:
	// the comparison costs an exact count of every replicated object on both
	// sides, which on a sharded source is every shard per collection. It ran
	// every sixty seconds because monitor_interval was the only knob there was.
	{"config_global", "row_count_interval_seconds", "INTEGER NOT NULL DEFAULT 3600"},
	// On, because it was sent before there was a switch for it.
	{"config_global", "daily_report_enabled", "INTEGER NOT NULL DEFAULT 1"},
	{"config_global", "daily_report_time", "TEXT NOT NULL DEFAULT '00:05'"},
	// Off, because nothing sent it before.
	{"config_global", "backup_report_enabled", "INTEGER NOT NULL DEFAULT 0"},
	{"config_global", "backup_report_time", "TEXT NOT NULL DEFAULT '07:00'"},
	{"config_global", "backup_report_last", "DATETIME"},
	{"config_global", "backup_report_claimed_until", "DATETIME"},
	{"config_global", "backup_runs_since", "DATETIME"},
}

// addColumns adds each of those columns if it is missing. SQLite has no ADD
// COLUMN IF NOT EXISTS, and the error for one that is already there is not
// distinguishable by a code — so the columns are read first.
func addColumns(db *sql.DB) error {
	for _, add := range addedColumns {
		present, err := hasColumn(db, add.table, add.column)
		if err != nil {
			return err
		}
		if present {
			continue
		}
		if _, err := db.Exec(fmt.Sprintf(
			`ALTER TABLE %s ADD COLUMN %s %s`, add.table, add.column, add.definition)); err != nil {
			return fmt.Errorf("add %s.%s: %w", add.table, add.column, err)
		}
	}
	return nil
}

func hasColumn(db *sql.DB, table, column string) (bool, error) {
	rows, err := db.Query(fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return false, fmt.Errorf("read the columns of %s: %w", table, err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			cid                 int
			name, declType      string
			notNull, primaryKey int
			defaultValue        sql.NullString
		)
		if err := rows.Scan(&cid, &name, &declType, &notNull, &defaultValue, &primaryKey); err != nil {
			return false, fmt.Errorf("read the columns of %s: %w", table, err)
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}
