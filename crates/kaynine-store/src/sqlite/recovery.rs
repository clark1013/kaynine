use crate::sqlite::append::{apply_event, check_lease, LeaseCheck};
use crate::sqlite::connection::{internal, now_unix, state_to_str, store_err};
use kaynine_core::error::KaynineError;
use kaynine_core::ids::{EntryId, RunId, SessionId, ToolCallId};
use kaynine_core::message::{Message, ToolResultPayload};
use kaynine_core::store::{
    AuthoritativeEvent, EntryRecord, LeaseOwner, RecoveryReport, RunState, SteerState,
    ToolCallState,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

const APPROVAL_EXPIRED_TEXT: &str = "审批已过期";
const IN_DOUBT_TEXT: &str = "工具可能已经执行,但未记录到结果,不得假定可以安全重试";
const CANCELLED_TEXT: &str = "工具在执行前被取消";

enum SynthesisKind {
    ApprovalExpired,
    InDoubt,
    Cancelled,
}

struct SynthesisItem {
    call_id: ToolCallId,
    run_id: RunId,
    kind: SynthesisKind,
}

fn synthesized_entry(
    parent: Option<EntryId>,
    branch_id: &str,
    call_id: &ToolCallId,
    text: &str,
) -> EntryRecord {
    EntryRecord {
        entry_id: EntryId::generate(),
        parent_entry_id: parent,
        branch_id: kaynine_core::ids::BranchId(branch_id.to_string()),
        message: Message::ToolResult {
            results: vec![ToolResultPayload {
                call_id: call_id.clone(),
                is_error: true,
                text: text.to_string(),
            }],
        },
    }
}

// Call ids that already have a ToolResultRecorded entry: recovery must not
// synthesize a second result for them.
fn call_ids_with_results(
    tx: &rusqlite::Transaction<'_>,
    session_id: &SessionId,
) -> Result<std::collections::HashSet<String>, KaynineError> {
    let mut stmt = tx
        .prepare(
            "SELECT payload FROM session_events WHERE session_id = ?1 \
             AND payload LIKE '%\"kind\":\"ToolResultRecorded\"%'",
        )
        .map_err(store_err)?;
    let payloads = stmt
        .query_map([&session_id.0], |row| row.get::<_, String>(0))
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    drop(stmt);
    let mut ids = std::collections::HashSet::new();
    for payload in payloads {
        let event: AuthoritativeEvent =
            serde_json::from_str(&payload).map_err(|e| internal(e.to_string()))?;
        if let AuthoritativeEvent::ToolResultRecorded { call_id, .. } = event {
            ids.insert(call_id.0);
        }
    }
    Ok(ids)
}

fn branch_head(
    tx: &rusqlite::Transaction<'_>,
    branch_id: &str,
) -> Result<Option<EntryId>, KaynineError> {
    let head: Option<Option<String>> = tx
        .query_row(
            "SELECT head_entry_id FROM branches WHERE branch_id = ?1",
            [branch_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(store_err)?;
    Ok(head.flatten().map(EntryId))
}

pub(crate) fn recover_session(
    conn: &mut Connection,
    session_id: &SessionId,
    owner: &LeaseOwner,
) -> Result<RecoveryReport, KaynineError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(store_err)?;

    let current_revision: Option<i64> = tx
        .query_row(
            "SELECT current_revision FROM sessions WHERE session_id = ?1",
            [&session_id.0],
            |row| row.get(0),
        )
        .optional()
        .map_err(store_err)?;
    let Some(current_revision) = current_revision else {
        tx.rollback().ok();
        return Err(KaynineError::SessionNotFound);
    };

    match check_lease(&tx, session_id, owner)? {
        LeaseCheck::Ok => {}
        // A recovery attempt without current lease holdership means another
        // writer may still be alive; refuse rather than double-recover.
        LeaseCheck::NotHolder | LeaseCheck::Expired => {
            tx.rollback().ok();
            return Err(KaynineError::SessionBusy);
        }
    }

    let mut events: Vec<AuthoritativeEvent> = Vec::new();
    let mut interrupted_runs = Vec::new();
    let mut expired_approvals = Vec::new();
    let mut in_doubt_calls = Vec::new();
    let mut cancelled_calls = Vec::new();
    let mut synthesized_results = Vec::new();
    let mut unapplied_steers = Vec::new();

    // 1. Interrupt running runs.
    let mut stmt = tx
        .prepare("SELECT run_id FROM runs WHERE session_id = ?1 AND state = 'Running'")
        .map_err(store_err)?;
    let running = stmt
        .query_map([&session_id.0], |row| row.get::<_, String>(0))
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    drop(stmt);
    for run_id in running {
        tx.execute(
            "UPDATE runs SET state = ?1 WHERE run_id = ?2",
            rusqlite::params![state_to_str(&RunState::Interrupted)?, run_id],
        )
        .map_err(store_err)?;
        events.push(AuthoritativeEvent::RunTerminal {
            run_id: RunId(run_id.clone()),
            state: RunState::Interrupted,
            failure: None,
        });
        interrupted_runs.push(RunId(run_id));
    }

    // 2. Expire every waiting approval (regardless of deadline: the writer
    // that owned the approval decision is gone).
    let mut stmt = tx
        .prepare(
            "SELECT ar.call_id FROM approval_records ar \
             JOIN tool_calls tc ON tc.call_id = ar.call_id \
             JOIN runs r ON r.run_id = tc.run_id \
             WHERE r.session_id = ?1 AND ar.state = 'waiting'",
        )
        .map_err(store_err)?;
    let waiting: Vec<String> = stmt
        .query_map([&session_id.0], |row| row.get(0))
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    drop(stmt);
    for call_id in &waiting {
        tx.execute(
            "UPDATE approval_records SET state = 'expired' WHERE call_id = ?1",
            [call_id],
        )
        .map_err(store_err)?;
        expired_approvals.push(ToolCallId(call_id.clone()));
    }
    let approval_set: std::collections::HashSet<String> = waiting.into_iter().collect();

    // 3. Terminal handling for open tool calls, in insertion order.
    let has_result = call_ids_with_results(&tx, session_id)?;
    let mut stmt = tx
        .prepare(
            "SELECT tc.call_id, tc.run_id, tc.state, r.branch_id FROM tool_calls tc \
             JOIN runs r ON r.run_id = tc.run_id \
             WHERE r.session_id = ?1 AND tc.state IN ('Planned', 'Executing') \
             ORDER BY tc.rowid",
        )
        .map_err(store_err)?;
    let open_calls: Vec<(String, String, String, String)> = stmt
        .query_map([&session_id.0], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    drop(stmt);

    let mut items = Vec::new();
    for (call_id, run_id, state, _branch_id) in open_calls {
        // Idempotency: a call that already carries a result entry keeps it.
        if has_result.contains(&call_id) {
            continue;
        }
        let kind = if approval_set.contains(&call_id) {
            // The approval-expiry result closes this call; do not also
            // synthesize an in-doubt/cancelled result for it.
            SynthesisKind::ApprovalExpired
        } else if state == "Executing" {
            SynthesisKind::InDoubt
        } else {
            SynthesisKind::Cancelled
        };
        items.push(SynthesisItem {
            call_id: ToolCallId(call_id),
            run_id: RunId(run_id),
            kind,
        });
    }

    // Synthesized entries chain onto the run's branch head; track heads in
    // memory because the entries are only applied after this loop.
    let mut heads: std::collections::HashMap<String, Option<EntryId>> =
        std::collections::HashMap::new();
    for item in &items {
        let branch_id: String = tx
            .query_row(
                "SELECT branch_id FROM runs WHERE run_id = ?1",
                [&item.run_id.0],
                |row| row.get(0),
            )
            .map_err(store_err)?;
        let parent = match heads.get(&branch_id) {
            Some(head) => head.clone(),
            None => branch_head(&tx, &branch_id)?,
        };
        let text = match item.kind {
            SynthesisKind::ApprovalExpired => APPROVAL_EXPIRED_TEXT,
            SynthesisKind::InDoubt => IN_DOUBT_TEXT,
            SynthesisKind::Cancelled => CANCELLED_TEXT,
        };
        let entry = synthesized_entry(parent, &branch_id, &item.call_id, text);
        heads.insert(branch_id, Some(entry.entry_id.clone()));
        events.push(AuthoritativeEvent::ToolResultRecorded {
            entry,
            call_id: item.call_id.clone(),
            synthesized: true,
        });
        synthesized_results.push(item.call_id.clone());
        match item.kind {
            SynthesisKind::ApprovalExpired => {}
            SynthesisKind::InDoubt => in_doubt_calls.push(item.call_id.clone()),
            SynthesisKind::Cancelled => cancelled_calls.push(item.call_id.clone()),
        }
    }

    // 4. Queued steers become unapplied (state lives in the projection; no
    // event is appended for this transition).
    // queued_inputs.state stores the full serde serialization of SteerState
    // (unit variants are JSON strings, i.e. quoted), matching apply_event.
    let queued_state =
        serde_json::to_string(&SteerState::Queued).map_err(|e| internal(e.to_string()))?;
    let unapplied_state =
        serde_json::to_string(&SteerState::Unapplied).map_err(|e| internal(e.to_string()))?;
    let mut stmt = tx
        .prepare("SELECT steer_id FROM queued_inputs WHERE session_id = ?1 AND state = ?2")
        .map_err(store_err)?;
    let queued: Vec<String> = stmt
        .query_map(rusqlite::params![session_id.0, queued_state], |row| {
            row.get(0)
        })
        .map_err(store_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_err)?;
    drop(stmt);
    for steer_id in &queued {
        tx.execute(
            "UPDATE queued_inputs SET state = ?1 WHERE steer_id = ?2",
            rusqlite::params![unapplied_state, steer_id],
        )
        .map_err(store_err)?;
        unapplied_steers.push(steer_id.clone());
    }

    let mut revision = current_revision as u64;
    if !events.is_empty() {
        let now = now_unix(&tx)?;
        for event in &events {
            revision += 1;
            let payload = serde_json::to_string(event).map_err(|e| internal(e.to_string()))?;
            tx.execute(
                "INSERT INTO session_events (session_id, revision, payload) VALUES (?1, ?2, ?3)",
                rusqlite::params![session_id.0, revision as i64, payload],
            )
            .map_err(store_err)?;
            apply_event(&tx, session_id, event)?;
        }
        // The ToolResultRecorded projection marks calls Failed; recovery's
        // authoritative terminal states override that after the fact.
        for call_id in &in_doubt_calls {
            tx.execute(
                "UPDATE tool_calls SET state = ?1 WHERE call_id = ?2",
                rusqlite::params![state_to_str(&ToolCallState::InDoubt)?, call_id.0],
            )
            .map_err(store_err)?;
        }
        for call_id in &cancelled_calls {
            tx.execute(
                "UPDATE tool_calls SET state = ?1 WHERE call_id = ?2",
                rusqlite::params![state_to_str(&ToolCallState::CancelledBySystem)?, call_id.0],
            )
            .map_err(store_err)?;
        }
        tx.execute(
            "UPDATE sessions SET current_revision = ?1, updated_at_unix = ?2 WHERE session_id = ?3",
            rusqlite::params![revision as i64, now, session_id.0],
        )
        .map_err(store_err)?;
    }
    tx.commit().map_err(store_err)?;

    Ok(RecoveryReport {
        session_id: session_id.clone(),
        new_revision: revision,
        interrupted_runs,
        expired_approvals,
        in_doubt_calls,
        cancelled_calls,
        synthesized_results,
        unapplied_steers,
    })
}
