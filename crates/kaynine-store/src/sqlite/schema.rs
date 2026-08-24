use kaynine_core::error::{KaynineError, StoreError};
use rusqlite::Connection;

const SCHEMA_V1: &str = r#"
CREATE TABLE sessions (
  session_id TEXT PRIMARY KEY,
  definition_id TEXT NOT NULL,
  definition_version INTEGER NOT NULL,
  default_model TEXT NOT NULL,
  created_at_unix INTEGER NOT NULL,
  updated_at_unix INTEGER NOT NULL,
  current_revision INTEGER NOT NULL DEFAULT 0,
  metadata TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE session_events (
  session_id TEXT NOT NULL REFERENCES sessions(session_id),
  revision INTEGER NOT NULL,
  payload TEXT NOT NULL,
  PRIMARY KEY (session_id, revision)
);
CREATE TABLE branches (
  branch_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL REFERENCES sessions(session_id),
  head_entry_id TEXT,
  needs_compaction INTEGER NOT NULL DEFAULT 0,
  created_at_unix INTEGER NOT NULL
);
CREATE INDEX idx_branches_session ON branches(session_id);
CREATE TABLE entries (
  entry_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL REFERENCES sessions(session_id),
  parent_entry_id TEXT,
  payload TEXT NOT NULL
);
CREATE INDEX idx_entries_session ON entries(session_id);
CREATE TABLE runs (
  run_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL REFERENCES sessions(session_id),
  branch_id TEXT NOT NULL,
  state TEXT NOT NULL,
  model TEXT NOT NULL,
  reasoning TEXT NOT NULL,
  failure TEXT,
  started_at_unix INTEGER NOT NULL
);
CREATE INDEX idx_runs_session ON runs(session_id);
CREATE TABLE tool_calls (
  call_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(run_id),
  turn INTEGER NOT NULL,
  name TEXT NOT NULL,
  arguments TEXT NOT NULL,
  state TEXT NOT NULL
);
CREATE TABLE summaries (
  summary_id TEXT PRIMARY KEY,
  branch_id TEXT NOT NULL REFERENCES branches(branch_id),
  covered_until_entry TEXT NOT NULL,
  payload TEXT NOT NULL
);
CREATE TABLE approval_records (
  call_id TEXT PRIMARY KEY REFERENCES tool_calls(call_id),
  state TEXT NOT NULL,
  deadline_unix INTEGER NOT NULL,
  payload TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE queued_inputs (
  steer_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL REFERENCES sessions(session_id),
  content TEXT NOT NULL,
  state TEXT NOT NULL,
  received_at_unix INTEGER NOT NULL
);
CREATE TABLE policy_grants (
  grant_id TEXT PRIMARY KEY,
  namespace TEXT NOT NULL,
  payload TEXT NOT NULL
);
CREATE TABLE blobs (
  sha256 TEXT PRIMARY KEY,
  byte_len INTEGER NOT NULL,
  data BLOB NOT NULL
);
CREATE TABLE writer_leases (
  session_id TEXT PRIMARY KEY REFERENCES sessions(session_id),
  owner_id TEXT NOT NULL,
  generation INTEGER NOT NULL,
  expires_at_unix INTEGER NOT NULL
);
CREATE TABLE command_results (
  command_id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  result TEXT
);
"#;

pub(crate) const CURRENT_USER_VERSION: i64 = 2;

pub(crate) fn migrate(conn: &mut Connection) -> Result<(), KaynineError> {
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(crate::sqlite::connection::store_err)?;
    match version {
        CURRENT_USER_VERSION => Ok(()),
        0 | 1 => {
            // Fresh DBs apply v1 then v2 sequentially, ending at
            // user_version=2. There is no deployed v1 data to backfill
            // (fresh project); the v2 column default '' is only a
            // placeholder for legacy rows, and new writes always
            // populate branch_id.
            let tx = conn
                .transaction()
                .map_err(crate::sqlite::connection::store_err)?;
            if version == 0 {
                tx.execute_batch(SCHEMA_V1)
                    .map_err(crate::sqlite::connection::store_err)?;
            }
            tx.execute_batch("ALTER TABLE entries ADD COLUMN branch_id TEXT NOT NULL DEFAULT '';")
                .map_err(crate::sqlite::connection::store_err)?;
            tx.pragma_update(None, "user_version", CURRENT_USER_VERSION)
                .map_err(crate::sqlite::connection::store_err)?;
            tx.commit().map_err(crate::sqlite::connection::store_err)?;
            Ok(())
        }
        other => Err(KaynineError::Store(StoreError::Internal(format!(
            "unsupported schema user_version: {other}"
        )))),
    }
}
