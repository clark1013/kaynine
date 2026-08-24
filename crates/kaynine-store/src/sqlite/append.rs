use crate::sqlite::connection::{get_session, internal, now_unix, state_to_str, store_err};
use kaynine_core::error::KaynineError;
use kaynine_core::ids::{BranchId, EntryId, SessionId};
use kaynine_core::message::BinaryRef;
use kaynine_core::store::{
    AppendOutcome, AuthoritativeEvent, BranchRecord, CommandOutcome, CommandRecord,
    CreateSessionRequest, EntryRecord, ForkOutcome, ForkRequest, LeaseOwner, SessionRecord,
    ToolCallState,
};
use rusqlite::{Connection, ErrorCode, OptionalExtension, TransactionBehavior};

pub(crate) const DEFAULT_BRANCH_SUFFIX: &str = "_branch_main";

/// How a command row must be written inside the caller's transaction so the
/// command result commits atomically with the main effect (no crash window
/// between the effect and the recorded result).
pub(crate) enum TxCommand {
    /// No row exists yet; write it (with result) in the same transaction.
    Insert,
    /// A row exists with a NULL result (a prior crash after the old two-step
    /// flow); fill in the result in the same transaction.
    Update,
    /// The command already completed; carry its stored result.
    Done(serde_json::Value),
}

pub(crate) fn prepare_command_in_tx(
    tx: &rusqlite::Transaction<'_>,
    command: &CommandRecord,
) -> Result<TxCommand, KaynineError> {
    let stored: Option<(String, String, Option<String>)> = tx
        .query_row(
            "SELECT kind, request_hash, result FROM command_results WHERE command_id = ?1",
            [&command.command_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(store_err)?;
    match stored {
        None => Ok(TxCommand::Insert),
        Some((kind, request_hash, result)) => {
            if kind != command.kind || request_hash != command.request_hash {
                return Err(KaynineError::IdempotencyConflict);
            }
            match result {
                None => Ok(TxCommand::Update),
                Some(text) => {
                    let value = serde_json::from_str(&text).map_err(|e| internal(e.to_string()))?;
                    Ok(TxCommand::Done(value))
                }
            }
        }
    }
}

pub(crate) fn store_command_result_in_tx(
    tx: &rusqlite::Transaction<'_>,
    command: &CommandRecord,
    plan: &TxCommand,
    result: &serde_json::Value,
) -> Result<(), KaynineError> {
    let result_text = serde_json::to_string(result).map_err(|e| internal(e.to_string()))?;
    match plan {
        TxCommand::Insert => {
            tx.execute(
                "INSERT INTO command_results (command_id, kind, request_hash, result) \
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![
                    command.command_id,
                    command.kind,
                    command.request_hash,
                    result_text
                ],
            )
            .map_err(store_err)?;
        }
        TxCommand::Update => {
            tx.execute(
                "UPDATE command_results SET result = ?1 WHERE command_id = ?2",
                rusqlite::params![result_text, command.command_id],
            )
            .map_err(store_err)?;
        }
        TxCommand::Done(_) => {}
    }
    Ok(())
}

pub(crate) fn create_session(
    conn: &mut Connection,
    request: &CreateSessionRequest,
) -> Result<SessionRecord, KaynineError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(store_err)?;

    // The command row and its result live in the same transaction as the
    // session/branch inserts: a crash can no longer leave a NULL result
    // behind, so a retry replays the stored SessionRecord instead of
    // failing with "session exists".
    let mut command_plan = None;
    if let Some(command) = &request.command {
        let plan = prepare_command_in_tx(&tx, command)?;
        if let TxCommand::Done(result) = plan {
            let record: SessionRecord =
                serde_json::from_value(result).map_err(|e| internal(e.to_string()))?;
            return Ok(record); // tx drops -> rollback; no second insert
        }
        command_plan = Some(plan);
    }

    let now = now_unix(&tx)?;
    let inserted = tx
        .execute(
            "INSERT INTO sessions (session_id, definition_id, definition_version, default_model, \
             created_at_unix, updated_at_unix, current_revision, metadata) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?5, 0, ?6)",
            rusqlite::params![
                request.session_id.0,
                request.definition_id,
                request.definition_version,
                request.default_model.0,
                now,
                serde_json::to_string(&request.metadata).map_err(|e| internal(e.to_string()))?,
            ],
        )
        .map_err(|e| match e {
            rusqlite::Error::SqliteFailure(failure, _)
                if failure.code == ErrorCode::ConstraintViolation =>
            {
                internal("session exists")
            }
            other => store_err(other),
        })?;
    if inserted != 1 {
        return Err(internal("session exists"));
    }
    tx.execute(
        "INSERT INTO branches (branch_id, session_id, head_entry_id, needs_compaction, created_at_unix) \
         VALUES (?1, ?2, NULL, 0, ?3)",
        rusqlite::params![
            format!("{}{}", request.session_id.0, DEFAULT_BRANCH_SUFFIX),
            request.session_id.0,
            now
        ],
    )
    .map_err(store_err)?;

    if let Some(command) = &request.command {
        // The session row is visible inside the tx; serialize the same record
        // shape get_session returns, with the projection values.
        let record = SessionRecord {
            session_id: SessionId(request.session_id.0.clone()),
            definition_id: request.definition_id.clone(),
            definition_version: request.definition_version,
            default_model: kaynine_core::ids::ModelId(request.default_model.0.clone()),
            created_at_unix: now,
            updated_at_unix: now,
            current_revision: 0,
            metadata: request.metadata.clone(),
        };
        let plan = command_plan.expect("plan captured above");
        let result = serde_json::to_value(&record).map_err(|e| internal(e.to_string()))?;
        store_command_result_in_tx(&tx, command, &plan, &result)?;
        tx.commit().map_err(store_err)?;
        return Ok(record);
    }
    tx.commit().map_err(store_err)?;

    get_session(conn, &request.session_id)?.ok_or_else(|| internal("session missing after insert"))
}

pub(crate) fn record_command(
    conn: &Connection,
    command: &CommandRecord,
) -> Result<CommandOutcome, KaynineError> {
    // Result is always stored as NULL first; the caller completes it after success.
    let insert = conn.execute(
        "INSERT INTO command_results (command_id, kind, request_hash, result) VALUES (?1, ?2, ?3, NULL)",
        rusqlite::params![command.command_id, command.kind, command.request_hash],
    );
    match insert {
        Ok(_) => Ok(CommandOutcome::Accepted),
        Err(rusqlite::Error::SqliteFailure(failure, _))
            if failure.code == ErrorCode::ConstraintViolation =>
        {
            let stored: Option<(String, String, Option<String>)> = conn
                .query_row(
                    "SELECT kind, request_hash, result FROM command_results WHERE command_id = ?1",
                    [&command.command_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(store_err)?;
            let Some((kind, request_hash, result)) = stored else {
                return Err(internal("command row missing after conflict"));
            };
            if kind != command.kind || request_hash != command.request_hash {
                return Ok(CommandOutcome::Conflict);
            }
            match result {
                None => Ok(CommandOutcome::Accepted),
                Some(text) => {
                    let value = serde_json::from_str(&text).map_err(|e| internal(e.to_string()))?;
                    Ok(CommandOutcome::Duplicate(CommandRecord {
                        command_id: command.command_id.clone(),
                        kind,
                        request_hash,
                        result: Some(value),
                    }))
                }
            }
        }
        Err(e) => Err(store_err(e)),
    }
}

pub(crate) fn complete_command(
    conn: &Connection,
    command_id: &str,
    result: serde_json::Value,
) -> Result<(), KaynineError> {
    let updated = conn
        .execute(
            "UPDATE command_results SET result = ?1 WHERE command_id = ?2",
            rusqlite::params![
                serde_json::to_string(&result).map_err(|e| internal(e.to_string()))?,
                command_id
            ],
        )
        .map_err(store_err)?;
    if updated != 1 {
        return Err(internal(format!("command not found: {command_id}")));
    }
    Ok(())
}

pub(crate) fn load_blob(conn: &Connection, sha256: &str) -> Result<Option<Vec<u8>>, KaynineError> {
    conn.query_row(
        "SELECT data FROM blobs WHERE sha256 = ?1",
        [sha256],
        |row| row.get(0),
    )
    .optional()
    .map_err(store_err)
}

pub(crate) enum LeaseCheck {
    Ok,
    NotHolder,
    Expired,
}

pub(crate) fn check_lease(
    tx: &rusqlite::Transaction<'_>,
    session_id: &SessionId,
    owner: &LeaseOwner,
) -> Result<LeaseCheck, KaynineError> {
    let stored: Option<(String, i64, i64)> = tx
        .query_row(
            "SELECT owner_id, generation, expires_at_unix FROM writer_leases WHERE session_id = ?1",
            [&session_id.0],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(store_err)?;
    let Some((owner_id, generation, expires_at)) = stored else {
        return Ok(LeaseCheck::NotHolder);
    };
    if owner_id != owner.owner_id || generation as u64 != owner.generation {
        return Ok(LeaseCheck::NotHolder);
    }
    let now = now_unix(tx)?;
    if expires_at < now {
        return Ok(LeaseCheck::Expired);
    }
    Ok(LeaseCheck::Ok)
}

fn insert_entry(
    tx: &rusqlite::Transaction<'_>,
    session_id: &SessionId,
    entry: &EntryRecord,
) -> Result<(), KaynineError> {
    let payload = serde_json::to_string(entry).map_err(|e| internal(e.to_string()))?;
    tx.execute(
        "INSERT INTO entries (entry_id, session_id, parent_entry_id, branch_id, payload) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params![
            entry.entry_id.0,
            session_id.0,
            entry.parent_entry_id.as_ref().map(|i| i.0.clone()),
            entry.branch_id.0,
            payload
        ],
    )
    .map_err(store_err)?;
    // The entry explicitly targets one branch; only that branch's head moves,
    // and only if its current head is the entry's parent. This keeps a fork
    // taken at the source branch's head from being dragged along when the
    // source branch appends (and vice versa).
    let advanced = tx
        .execute(
            "UPDATE branches SET head_entry_id = ?1 \
             WHERE branch_id = ?2 AND session_id = ?3 \
             AND (head_entry_id = ?4 OR (head_entry_id IS NULL AND ?4 IS NULL))",
            rusqlite::params![
                entry.entry_id.0,
                entry.branch_id.0,
                session_id.0,
                entry.parent_entry_id.as_ref().map(|i| i.0.clone()),
            ],
        )
        .map_err(store_err)?;
    if advanced != 1 {
        return Err(internal("entry parent does not match branch head"));
    }
    Ok(())
}

fn insert_branch_row(
    tx: &rusqlite::Transaction<'_>,
    branch: &BranchRecord,
) -> Result<(), KaynineError> {
    tx.execute(
        "INSERT INTO branches (branch_id, session_id, head_entry_id, needs_compaction, created_at_unix) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params![
            branch.branch_id.0,
            branch.session_id.0,
            branch.head_entry_id.as_ref().map(|i| i.0.clone()),
            branch.needs_compaction as i64,
            branch.created_at_unix
        ],
    )
    .map_err(store_err)?;
    Ok(())
}

pub(crate) fn apply_event(
    tx: &rusqlite::Transaction<'_>,
    session_id: &SessionId,
    event: &AuthoritativeEvent,
) -> Result<(), KaynineError> {
    match event {
        AuthoritativeEvent::UserMessageAccepted { entry }
        | AuthoritativeEvent::AssistantMessagePersisted { entry } => {
            insert_entry(tx, session_id, entry)
        }
        AuthoritativeEvent::ToolResultRecorded {
            entry,
            call_id,
            synthesized: _,
        } => {
            insert_entry(tx, session_id, entry)?;
            let is_error = match &entry.message {
                kaynine_core::message::Message::ToolResult { results } => results
                    .iter()
                    .find(|payload| &payload.call_id == call_id)
                    .map(|payload| payload.is_error)
                    .unwrap_or(false),
                _ => false,
            };
            let state = state_to_str(if is_error {
                &ToolCallState::Failed
            } else {
                &ToolCallState::Succeeded
            })?;
            tx.execute(
                "UPDATE tool_calls SET state = ?1 WHERE call_id = ?2",
                rusqlite::params![state, call_id.0],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::RunStarted { run } => {
            tx.execute(
                "INSERT INTO runs (run_id, session_id, branch_id, state, model, reasoning, failure, started_at_unix) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, CASE WHEN ?8 = 0 THEN (SELECT unixepoch()) ELSE ?8 END)",
                rusqlite::params![
                    run.run_id.0,
                    run.session_id.0,
                    run.branch_id.0,
                    state_to_str(&run.state)?,
                    run.model.0,
                    serde_json::to_string(&run.reasoning).map_err(|e| internal(e.to_string()))?,
                    match &run.failure {
                        Some(failure) => Some(
                            serde_json::to_string(failure)
                                .map_err(|e| internal(e.to_string()))?,
                        ),
                        None => None,
                    },
                    run.started_at_unix
                ],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::RunTerminal {
            run_id,
            state,
            failure,
        } => {
            tx.execute(
                "UPDATE runs SET state = ?1, failure = ?2 WHERE run_id = ?3",
                rusqlite::params![
                    state_to_str(state)?,
                    match failure {
                        Some(f) => {
                            Some(serde_json::to_string(f).map_err(|e| internal(e.to_string()))?)
                        }
                        None => None,
                    },
                    run_id.0
                ],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::ToolCallPlanned { call } => {
            tx.execute(
                "INSERT INTO tool_calls (call_id, run_id, turn, name, arguments, state) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    call.call_id.0,
                    call.run_id.0,
                    call.turn,
                    call.name,
                    serde_json::to_string(&call.arguments).map_err(|e| internal(e.to_string()))?,
                    state_to_str(&call.state)?
                ],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::ApprovalRequested {
            call_id,
            deadline_unix,
        } => {
            tx.execute(
                "INSERT OR REPLACE INTO approval_records (call_id, state, deadline_unix, payload) \
                 VALUES (?1, 'waiting', ?2, ?3)",
                rusqlite::params![
                    call_id.0,
                    deadline_unix,
                    serde_json::to_string(&serde_json::json!({ "call_id": call_id.0 }))
                        .map_err(|e| internal(e.to_string()))?
                ],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::ApprovalResolved { call_id, approved } => {
            tx.execute(
                "UPDATE approval_records SET state = ?1 WHERE call_id = ?2",
                rusqlite::params![if *approved { "resolved" } else { "denied" }, call_id.0],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::SteerQueued { steer } => {
            tx.execute(
                "INSERT INTO queued_inputs (steer_id, session_id, content, state, received_at_unix) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![
                    steer.steer_id,
                    steer.session_id.0,
                    steer.content,
                    serde_json::to_string(&steer.state).map_err(|e| internal(e.to_string()))?,
                    steer.received_at_unix
                ],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::SteerApplied { steer_id, entry } => {
            insert_entry(tx, session_id, entry)?;
            tx.execute(
                "UPDATE queued_inputs SET state = ?1 WHERE steer_id = ?2",
                rusqlite::params![
                    serde_json::to_string(&kaynine_core::store::SteerState::Applied {
                        entry_id: entry.entry_id.clone()
                    })
                    .map_err(|e| internal(e.to_string()))?,
                    steer_id
                ],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::BranchForked { new_branch, .. } => insert_branch_row(tx, new_branch),
        AuthoritativeEvent::SummaryCheckpoint { summary } => {
            tx.execute(
                "INSERT INTO summaries (summary_id, branch_id, covered_until_entry, payload) \
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![
                    summary.summary_id,
                    summary.branch_id.0,
                    summary.covered_until_entry.0,
                    serde_json::to_string(summary).map_err(|e| internal(e.to_string()))?
                ],
            )
            .map_err(store_err)?;
            tx.execute(
                "UPDATE branches SET needs_compaction = 0 WHERE branch_id = ?1",
                [&summary.branch_id.0],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::ModelChanged {
            model,
            reasoning: _,
        } => {
            tx.execute(
                "UPDATE sessions SET default_model = ?1, updated_at_unix = (SELECT unixepoch()) WHERE session_id = ?2",
                rusqlite::params![model.0, session_id.0],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::SessionMetadataUpdated { metadata } => {
            let encoded = serde_json::to_string(metadata).map_err(|e| internal(e.to_string()))?;
            tx.execute(
                "UPDATE sessions SET metadata = ?1, updated_at_unix = (SELECT unixepoch()) WHERE session_id = ?2",
                rusqlite::params![encoded, session_id.0],
            )
            .map_err(store_err)?;
            Ok(())
        }
        AuthoritativeEvent::TurnStarted { .. }
        | AuthoritativeEvent::TurnCompleted { .. }
        | AuthoritativeEvent::PermissionDecided { .. } => Ok(()),
    }
}

pub(crate) fn append_events(
    conn: &mut Connection,
    session_id: &SessionId,
    expected_revision: u64,
    owner: &LeaseOwner,
    events: &[AuthoritativeEvent],
    blobs: &[(BinaryRef, Vec<u8>)],
) -> Result<AppendOutcome, KaynineError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(store_err)?;

    let current_revision: i64 = match tx
        .query_row(
            "SELECT current_revision FROM sessions WHERE session_id = ?1",
            [&session_id.0],
            |row| row.get(0),
        )
        .optional()
        .map_err(store_err)?
    {
        Some(revision) => revision,
        None => {
            tx.rollback().ok();
            return Err(KaynineError::SessionNotFound);
        }
    };
    if current_revision as u64 != expected_revision {
        tx.rollback().ok();
        return Ok(AppendOutcome::RevisionConflict {
            current_revision: current_revision as u64,
        });
    }

    match check_lease(&tx, session_id, owner)? {
        LeaseCheck::NotHolder => {
            tx.rollback().ok();
            return Ok(AppendOutcome::NotLeaseHolder);
        }
        LeaseCheck::Expired => {
            tx.rollback().ok();
            return Ok(AppendOutcome::LeaseExpired);
        }
        LeaseCheck::Ok => {}
    }

    for (reference, data) in blobs {
        tx.execute(
            "INSERT OR IGNORE INTO blobs (sha256, byte_len, data) VALUES (?1, ?2, ?3)",
            rusqlite::params![reference.sha256, reference.byte_len, data],
        )
        .map_err(store_err)?;
    }

    let mut revision = current_revision as u64;
    for event in events {
        revision += 1;
        let payload = serde_json::to_string(event).map_err(|e| internal(e.to_string()))?;
        tx.execute(
            "INSERT INTO session_events (session_id, revision, payload) VALUES (?1, ?2, ?3)",
            rusqlite::params![session_id.0, revision as i64, payload],
        )
        .map_err(store_err)?;
        apply_event(&tx, session_id, event)?;
    }

    tx.execute(
        "UPDATE sessions SET current_revision = ?1, updated_at_unix = (SELECT unixepoch()) WHERE session_id = ?2",
        rusqlite::params![revision as i64, session_id.0],
    )
    .map_err(store_err)?;
    tx.commit().map_err(store_err)?;
    Ok(AppendOutcome::Appended {
        new_revision: revision,
    })
}

pub(crate) fn fork_branch(
    conn: &mut Connection,
    request: &ForkRequest,
) -> Result<ForkOutcome, KaynineError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(store_err)?;

    // Command row and result commit atomically with the fork (see
    // create_session). A completed duplicate still surfaces as an
    // idempotency error: a fork outcome cannot be replayed, the caller
    // must re-read state.
    let mut command_plan = None;
    if let Some(command) = &request.command {
        match prepare_command_in_tx(&tx, command)? {
            TxCommand::Done(_) => return Err(KaynineError::IdempotencyConflict),
            plan => command_plan = Some(plan),
        }
    }

    let current_revision: Option<i64> = tx
        .query_row(
            "SELECT current_revision FROM sessions WHERE session_id = ?1",
            [&request.session_id.0],
            |row| row.get(0),
        )
        .optional()
        .map_err(store_err)?;
    let Some(current_revision) = current_revision else {
        tx.rollback().ok();
        return Err(KaynineError::SessionNotFound);
    };
    if current_revision as u64 != request.expected_revision {
        tx.rollback().ok();
        return Ok(ForkOutcome::RevisionConflict {
            current_revision: current_revision as u64,
        });
    }

    match check_lease(&tx, &request.session_id, &request.owner)? {
        // ForkOutcome has no LeaseExpired variant; expiry implies loss of
        // holdership either way.
        LeaseCheck::NotHolder | LeaseCheck::Expired => {
            tx.rollback().ok();
            return Ok(ForkOutcome::NotLeaseHolder);
        }
        LeaseCheck::Ok => {}
    }

    let running: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM runs WHERE session_id = ?1 AND state = 'Running'",
            [&request.session_id.0],
            |row| row.get(0),
        )
        .map_err(store_err)?;
    if running > 0 {
        tx.rollback().ok();
        return Ok(ForkOutcome::SessionBusy);
    }

    let head_entry_id: Option<Option<String>> = tx
        .query_row(
            "SELECT head_entry_id FROM branches WHERE branch_id = ?1 AND session_id = ?2",
            rusqlite::params![request.from_branch_id.0, request.session_id.0],
            |row| row.get(0),
        )
        .optional()
        .map_err(store_err)?;
    let Some(head_entry_id) = head_entry_id else {
        tx.rollback().ok();
        return Err(internal("from_branch not found"));
    };

    let head_path = walk_ancestors(&tx, head_entry_id)?;
    if !head_path.contains(&request.from_entry_id.0) {
        tx.rollback().ok();
        return Ok(ForkOutcome::NotAncestorOfHead);
    }
    let fork_path = walk_ancestors(&tx, Some(request.from_entry_id.0.clone()))?;

    let mut stmt = tx
        .prepare("SELECT covered_until_entry FROM summaries WHERE branch_id = ?1")
        .map_err(store_err)?;
    let covered: Vec<String> = stmt
        .query_map([&request.from_branch_id.0], |row| row.get(0))
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    drop(stmt);
    let needs_compaction = covered.iter().any(|entry| !fork_path.contains(entry));

    let now = now_unix(&tx)?;
    let branch = BranchRecord {
        branch_id: BranchId(request.new_branch_id.0.clone()),
        session_id: SessionId(request.session_id.0.clone()),
        head_entry_id: Some(EntryId(request.from_entry_id.0.clone())),
        needs_compaction,
        created_at_unix: now,
    };
    let new_revision = current_revision as u64 + 1;
    let event = AuthoritativeEvent::BranchForked {
        new_branch: branch.clone(),
        from_branch_id: BranchId(request.from_branch_id.0.clone()),
        from_entry_id: Some(EntryId(request.from_entry_id.0.clone())),
    };
    tx.execute(
        "INSERT INTO session_events (session_id, revision, payload) VALUES (?1, ?2, ?3)",
        rusqlite::params![
            request.session_id.0,
            new_revision as i64,
            serde_json::to_string(&event).map_err(|e| internal(e.to_string()))?
        ],
    )
    .map_err(store_err)?;
    insert_branch_row(&tx, &branch)?;
    tx.execute(
        "UPDATE sessions SET current_revision = ?1, updated_at_unix = ?2 WHERE session_id = ?3",
        rusqlite::params![new_revision as i64, now, request.session_id.0],
    )
    .map_err(store_err)?;
    if let Some(command) = &request.command {
        let plan = command_plan.expect("plan captured above");
        let result = serde_json::json!({"forked": true, "branch_id": branch.branch_id.0});
        store_command_result_in_tx(&tx, command, &plan, &result)?;
    }
    tx.commit().map_err(store_err)?;

    Ok(ForkOutcome::Forked {
        branch,
        new_revision,
    })
}

fn walk_ancestors(
    tx: &rusqlite::Transaction<'_>,
    from: Option<String>,
) -> Result<Vec<String>, KaynineError> {
    let mut path = Vec::new();
    let mut current = from;
    while let Some(id) = current {
        if path.len() > 10_000 {
            return Err(internal(
                "entry chain exceeds 10000 entries; cycle suspected",
            ));
        }
        let parent: Option<Option<String>> = tx
            .query_row(
                "SELECT parent_entry_id FROM entries WHERE entry_id = ?1",
                [&id],
                |row| row.get(0),
            )
            .optional()
            .map_err(store_err)?;
        let Some(parent) = parent else {
            return Err(internal(format!("entry not found: {id}")));
        };
        path.push(id.clone());
        current = parent;
    }
    Ok(path)
}
