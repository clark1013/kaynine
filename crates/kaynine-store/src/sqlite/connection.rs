use kaynine_core::error::{KaynineError, StoreError};
use kaynine_core::ids::{EntryId, SessionId};
use kaynine_core::store::{
    BranchRecord, EntryRecord, LeaseOwner, SessionRecord, SteerRecord, SteerState, ToolCallRecord,
    ToolCallState,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row};
use std::path::Path;

pub(crate) fn store_err(e: rusqlite::Error) -> KaynineError {
    KaynineError::Store(StoreError::Internal(e.to_string()))
}

pub(crate) fn internal(msg: impl Into<String>) -> KaynineError {
    KaynineError::Store(StoreError::Internal(msg.into()))
}

pub(crate) fn now_unix(conn: &Connection) -> Result<i64, KaynineError> {
    // All timestamps come from the SQLite clock so every process sharing the
    // DB file agrees on time (lease expiry, audit ordering).
    conn.query_row("SELECT unixepoch()", [], |row| row.get(0))
        .map_err(store_err)
}

pub(crate) fn open(path: &Path) -> Result<Connection, KaynineError> {
    let mut conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
    )
    .map_err(store_err)?;
    conn.pragma_update(None, "journal_mode", "WAL")
        .and_then(|_| conn.pragma_update(None, "foreign_keys", "ON"))
        .and_then(|_| conn.pragma_update(None, "busy_timeout", 5000))
        .map_err(store_err)?;
    super::schema::migrate(&mut conn)?;
    Ok(conn)
}

fn row_to_session(row: &Row<'_>) -> rusqlite::Result<SessionRecord> {
    let metadata_text: String = row.get(7)?;
    Ok(SessionRecord {
        session_id: SessionId(row.get(0)?),
        definition_id: row.get(1)?,
        definition_version: row.get(2)?,
        default_model: kaynine_core::ids::ModelId(row.get(3)?),
        created_at_unix: row.get(4)?,
        updated_at_unix: row.get(5)?,
        current_revision: row.get::<_, i64>(6)? as u64,
        metadata: serde_json::from_str(&metadata_text).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(7, rusqlite::types::Type::Text, Box::new(e))
        })?,
    })
}

pub(crate) fn get_session(
    conn: &Connection,
    session_id: &SessionId,
) -> Result<Option<SessionRecord>, KaynineError> {
    conn.query_row(
        "SELECT session_id, definition_id, definition_version, default_model, \
         created_at_unix, updated_at_unix, current_revision, metadata \
         FROM sessions WHERE session_id = ?1",
        [&session_id.0],
        row_to_session,
    )
    .optional()
    .map_err(store_err)
}

pub(crate) fn list_sessions(conn: &Connection) -> Result<Vec<SessionRecord>, KaynineError> {
    let mut stmt = conn
        .prepare(
            "SELECT session_id, definition_id, definition_version, default_model, \
             created_at_unix, updated_at_unix, current_revision, metadata \
             FROM sessions ORDER BY created_at_unix",
        )
        .map_err(store_err)?;
    let rows = stmt
        .query_map([], row_to_session)
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    Ok(rows)
}

fn row_to_branch(row: &Row<'_>) -> rusqlite::Result<BranchRecord> {
    Ok(BranchRecord {
        branch_id: kaynine_core::ids::BranchId(row.get(0)?),
        session_id: SessionId(row.get(1)?),
        head_entry_id: row.get::<_, Option<String>>(2)?.map(EntryId),
        needs_compaction: row.get::<_, i64>(3)? != 0,
        created_at_unix: row.get(4)?,
    })
}

pub(crate) fn list_branches(
    conn: &Connection,
    session_id: &SessionId,
) -> Result<Vec<BranchRecord>, KaynineError> {
    let mut stmt = conn
        .prepare(
            "SELECT branch_id, session_id, head_entry_id, needs_compaction, created_at_unix \
             FROM branches WHERE session_id = ?1 ORDER BY created_at_unix",
        )
        .map_err(store_err)?;
    let rows = stmt
        .query_map([&session_id.0], row_to_branch)
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    Ok(rows)
}

pub(crate) fn load_chain(
    conn: &Connection,
    head_entry_id: &EntryId,
) -> Result<Vec<EntryRecord>, KaynineError> {
    let mut chain = Vec::new();
    let mut current = Some(head_entry_id.clone());
    while let Some(id) = current {
        if chain.len() > 10_000 {
            return Err(internal(
                "entry chain exceeds 10000 entries; cycle suspected",
            ));
        }
        let row: Option<(String, Option<String>, String)> = conn
            .query_row(
                "SELECT entry_id, parent_entry_id, payload FROM entries WHERE entry_id = ?1",
                [&id.0],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(store_err)?;
        match row {
            None => return Err(internal(format!("entry not found: {}", id.0))),
            Some((_entry_id, parent, payload)) => {
                let record: EntryRecord =
                    serde_json::from_str(&payload).map_err(|e| internal(e.to_string()))?;
                if record.entry_id != id {
                    return Err(internal("entry payload id mismatch"));
                }
                current = parent.map(EntryId);
                chain.push(record);
            }
        }
    }
    chain.reverse();
    Ok(chain)
}

pub(crate) fn state_from_str<T: serde::de::DeserializeOwned>(
    text: &str,
) -> Result<T, KaynineError> {
    serde_json::from_value(serde_json::Value::String(text.to_string()))
        .map_err(|e| internal(e.to_string()))
}

pub(crate) fn state_to_str<T: serde::Serialize>(value: &T) -> Result<String, KaynineError> {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .ok_or_else(|| internal("expected unit-variant state serialization"))
}

pub(crate) fn list_tool_calls(
    conn: &Connection,
    run_id: &kaynine_core::ids::RunId,
) -> Result<Vec<ToolCallRecord>, KaynineError> {
    let mut stmt = conn
        .prepare("SELECT call_id, run_id, turn, name, arguments, state FROM tool_calls WHERE run_id = ?1")
        .map_err(store_err)?;
    let rows = stmt
        .query_map([&run_id.0], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
            ))
        })
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    rows.into_iter()
        .map(|(call_id, run, turn, name, arguments, state)| {
            Ok(ToolCallRecord {
                call_id: kaynine_core::ids::ToolCallId(call_id),
                run_id: kaynine_core::ids::RunId(run),
                turn: turn as u32,
                name,
                arguments: serde_json::from_str(&arguments).map_err(|e| internal(e.to_string()))?,
                state: state_from_str::<ToolCallState>(&state)?,
            })
        })
        .collect()
}

type RunRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    i64,
);

pub(crate) fn get_run(
    conn: &Connection,
    run_id: &kaynine_core::ids::RunId,
) -> Result<Option<kaynine_core::store::RunRecord>, KaynineError> {
    let row: Option<RunRow> = conn
        .query_row(
            "SELECT run_id, session_id, branch_id, state, model, reasoning, failure, started_at_unix \
             FROM runs WHERE run_id = ?1",
            [&run_id.0],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            },
        )
        .optional()
        .map_err(store_err)?;
    let Some((run, session, branch, state, model, reasoning, failure, started_at)) = row else {
        return Ok(None);
    };
    Ok(Some(kaynine_core::store::RunRecord {
        run_id: kaynine_core::ids::RunId(run),
        session_id: SessionId(session),
        branch_id: kaynine_core::ids::BranchId(branch),
        state: state_from_str(&state)?,
        model: kaynine_core::ids::ModelId(model),
        reasoning: serde_json::from_str(&reasoning).map_err(|e| internal(e.to_string()))?,
        failure: match failure {
            Some(text) => Some(serde_json::from_str(&text).map_err(|e| internal(e.to_string()))?),
            None => None,
        },
        started_at_unix: started_at,
    }))
}

pub(crate) fn list_steers(
    conn: &Connection,
    session_id: &SessionId,
) -> Result<Vec<SteerRecord>, KaynineError> {
    let mut stmt = conn
        .prepare(
            "SELECT steer_id, session_id, content, state, received_at_unix \
             FROM queued_inputs WHERE session_id = ?1 ORDER BY received_at_unix",
        )
        .map_err(store_err)?;
    let rows = stmt
        .query_map([&session_id.0], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    rows.into_iter()
        .map(|(steer_id, session, content, state, received)| {
            Ok(SteerRecord {
                steer_id,
                session_id: SessionId(session),
                content,
                state: serde_json::from_str::<SteerState>(&state)
                    .map_err(|e| internal(e.to_string()))?,
                received_at_unix: received,
            })
        })
        .collect()
}

pub(crate) fn acquire_lease(
    conn: &mut Connection,
    session_id: &SessionId,
    owner_id: &str,
    ttl_secs: i64,
) -> Result<LeaseOwner, KaynineError> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(store_err)?;
    let now = now_unix(&tx)?;
    let existing: Option<(String, i64, i64)> = tx
        .query_row(
            "SELECT owner_id, generation, expires_at_unix FROM writer_leases WHERE session_id = ?1",
            [&session_id.0],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(store_err)?;
    let owner = match existing {
        None => {
            tx.execute(
                "INSERT INTO writer_leases (session_id, owner_id, generation, expires_at_unix) \
                 VALUES (?1, ?2, 1, ?3)",
                rusqlite::params![session_id.0, owner_id, now + ttl_secs],
            )
            .map_err(store_err)?;
            LeaseOwner {
                owner_id: owner_id.to_string(),
                generation: 1,
            }
        }
        Some((_current_owner, generation, expires_at)) => {
            if expires_at >= now {
                return Err(KaynineError::SessionBusy);
            }
            let new_generation = (generation as u64) + 1;
            tx.execute(
                "UPDATE writer_leases SET owner_id = ?1, generation = ?2, expires_at_unix = ?3 \
                 WHERE session_id = ?4",
                rusqlite::params![owner_id, new_generation, now + ttl_secs, session_id.0],
            )
            .map_err(store_err)?;
            LeaseOwner {
                owner_id: owner_id.to_string(),
                generation: new_generation,
            }
        }
    };
    tx.commit().map_err(store_err)?;
    Ok(owner)
}

pub(crate) fn renew_lease(
    conn: &mut Connection,
    session_id: &SessionId,
    owner: &LeaseOwner,
    ttl_secs: i64,
) -> Result<bool, KaynineError> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(store_err)?;
    let now = now_unix(&tx)?;
    let updated = tx
        .execute(
            "UPDATE writer_leases SET expires_at_unix = ?1 \
             WHERE session_id = ?2 AND owner_id = ?3 AND generation = ?4 AND expires_at_unix >= ?5",
            rusqlite::params![
                now + ttl_secs,
                session_id.0,
                owner.owner_id,
                owner.generation as i64,
                now
            ],
        )
        .map_err(store_err)?;
    tx.commit().map_err(store_err)?;
    Ok(updated == 1)
}

pub(crate) fn release_lease(
    conn: &Connection,
    session_id: &SessionId,
    owner: &LeaseOwner,
) -> Result<(), KaynineError> {
    conn.execute(
        "DELETE FROM writer_leases WHERE session_id = ?1 AND owner_id = ?2 AND generation = ?3",
        rusqlite::params![session_id.0, owner.owner_id, owner.generation as i64],
    )
    .map_err(store_err)?;
    Ok(())
}
