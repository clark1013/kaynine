use super::SqliteStore;
use kaynine_core::error::KaynineError;
use kaynine_core::ids::ProviderId;
use kaynine_core::ids::{BranchId, EntryId, ModelId, RunId, SessionId, ToolCallId};
use kaynine_core::message::{BinaryRef, Message, ToolResultPayload, Usage};
use kaynine_core::provider::ReasoningLevel;
use kaynine_core::store::{
    AppendOutcome, AuthoritativeEvent, CommandOutcome, CommandRecord, CreateSessionRequest,
    EntryRecord, ForkOutcome, ForkRequest, LeaseOwner, RunRecord, RunState, SessionStore,
    SteerRecord, SteerState, SummaryRecord, ToolCallRecord, ToolCallState,
};
use std::path::PathBuf;

async fn fresh_store() -> (SqliteStore, PathBuf) {
    let path = std::env::temp_dir().join(format!("kaynine-test-{}.db", uuid::Uuid::new_v4()));
    let store = SqliteStore::open(&path).expect("open store");
    (store, path)
}

struct TempStore(SqliteStore, PathBuf);

impl std::ops::Deref for TempStore {
    type Target = SqliteStore;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        cleanup(&self.1);
    }
}

fn cleanup(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{}", path.display(), suffix));
    }
}

fn session_id() -> SessionId {
    SessionId::from("session-1")
}

fn create_request() -> CreateSessionRequest {
    CreateSessionRequest {
        command: None,
        session_id: session_id(),
        definition_id: "defs/agent".to_string(),
        definition_version: 1,
        default_model: ModelId::from("model-1"),
        metadata: serde_json::json!({}),
    }
}

fn user_entry(id: &str, parent: Option<&str>) -> EntryRecord {
    EntryRecord {
        entry_id: EntryId::from(id),
        parent_entry_id: parent.map(EntryId::from),
        message: Message::User {
            blocks: vec![kaynine_core::message::ContentBlock::Text {
                text: format!("message {id}"),
            }],
        },
    }
}

fn run_record(state: RunState) -> RunRecord {
    RunRecord {
        run_id: RunId::from("run-1"),
        session_id: session_id(),
        branch_id: BranchId::from("session-1_branch_main"),
        state,
        model: ModelId::from("model-1"),
        reasoning: ReasoningLevel::Medium,
        failure: None,
        started_at_unix: 1,
    }
}

fn tool_call_record() -> ToolCallRecord {
    ToolCallRecord {
        call_id: ToolCallId::from("call-1"),
        run_id: RunId::from("run-1"),
        turn: 1,
        name: "bash".to_string(),
        arguments: serde_json::json!({}),
        state: ToolCallState::Planned,
    }
}

fn tool_result_entry(id: &str, parent: &str, call_id: &str, is_error: bool) -> EntryRecord {
    EntryRecord {
        entry_id: EntryId::from(id),
        parent_entry_id: Some(EntryId::from(parent)),
        message: Message::ToolResult {
            results: vec![ToolResultPayload {
                call_id: ToolCallId::from(call_id),
                is_error,
                text: "result".to_string(),
            }],
        },
    }
}

async fn new_session_with_lease() -> TempStore {
    let (store, path) = fresh_store().await;
    store
        .create_session(create_request())
        .await
        .expect("create");
    store
        .acquire_lease(&session_id(), "owner-a", 60)
        .await
        .expect("lease");
    TempStore(store, path)
}

fn owner() -> LeaseOwner {
    LeaseOwner {
        owner_id: "owner-a".to_string(),
        generation: 1,
    }
}

// ---------- Task 2: schema, migrations, connection ----------

#[tokio::test]
async fn user_version_is_one_and_migrate_idempotent() {
    let (store, path) = fresh_store().await;
    store.migrate().await.expect("second migrate");
    assert_eq!(store.raw_scalar("PRAGMA user_version"), 1);
    let sessions = store.raw_scalar("SELECT COUNT(*) FROM sessions");
    assert_eq!(sessions, 0);
    cleanup(&path);
}

#[tokio::test]
async fn wal_mode_enabled() {
    let (store, path) = fresh_store().await;
    assert_eq!(store.raw_string("PRAGMA journal_mode"), "wal");
    assert_eq!(store.raw_scalar("PRAGMA busy_timeout"), 5000);
    cleanup(&path);
}

// ---------- Task 3: append_events with projections ----------

#[tokio::test]
async fn append_assigns_consecutive_revisions() {
    let store = new_session_with_lease().await;
    let events = vec![
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e1", None),
        },
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e2", Some("e1")),
        },
    ];
    let outcome = store
        .append_events(&session_id(), 0, &owner(), events, vec![])
        .await
        .expect("append");
    assert_eq!(outcome, AppendOutcome::Appended { new_revision: 2 });

    let events = vec![AuthoritativeEvent::UserMessageAccepted {
        entry: user_entry("e3", Some("e2")),
    }];
    let outcome = store
        .append_events(&session_id(), 2, &owner(), events, vec![])
        .await
        .expect("append");
    assert_eq!(outcome, AppendOutcome::Appended { new_revision: 3 });
}

#[tokio::test]
async fn revision_conflict_reports_current() {
    let store = new_session_with_lease().await;
    let outcome = store
        .append_events(&session_id(), 7, &owner(), vec![], vec![])
        .await
        .expect("no error");
    assert_eq!(
        outcome,
        AppendOutcome::RevisionConflict {
            current_revision: 0
        }
    );
}

#[tokio::test]
async fn wrong_owner_rejected() {
    let store = new_session_with_lease().await;
    let wrong = LeaseOwner {
        owner_id: "owner-b".to_string(),
        generation: 1,
    };
    let outcome = store
        .append_events(&session_id(), 0, &wrong, vec![], vec![])
        .await
        .expect("no error");
    assert_eq!(outcome, AppendOutcome::NotLeaseHolder);

    let stale_generation = LeaseOwner {
        owner_id: "owner-a".to_string(),
        generation: 9,
    };
    let outcome = store
        .append_events(&session_id(), 0, &stale_generation, vec![], vec![])
        .await
        .expect("no error");
    assert_eq!(outcome, AppendOutcome::NotLeaseHolder);
}

#[tokio::test]
async fn expired_lease_rejected() {
    let store = new_session_with_lease().await;
    store.raw_exec("UPDATE writer_leases SET expires_at_unix = 0");
    let outcome = store
        .append_events(&session_id(), 0, &owner(), vec![], vec![])
        .await
        .expect("no error");
    assert_eq!(outcome, AppendOutcome::LeaseExpired);
}

#[tokio::test]
async fn user_message_creates_entry_and_moves_head() {
    let store = new_session_with_lease().await;
    let events = vec![
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e1", None),
        },
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e2", Some("e1")),
        },
    ];
    store
        .append_events(&session_id(), 0, &owner(), events, vec![])
        .await
        .expect("append");

    let branches = store.list_branches(&session_id()).await.expect("branches");
    assert_eq!(branches.len(), 1);
    assert_eq!(branches[0].head_entry_id, Some(EntryId::from("e2")));

    let chain = store.load_chain(&EntryId::from("e2")).await.expect("chain");
    assert_eq!(chain.len(), 2);
    assert_eq!(chain[0].entry_id, EntryId::from("e1"));
    assert_eq!(chain[1].entry_id, EntryId::from("e2"));
}

#[tokio::test]
async fn tool_result_updates_tool_call_state() {
    let store = new_session_with_lease().await;
    let events = vec![
        AuthoritativeEvent::RunStarted {
            run: run_record(RunState::Running),
        },
        AuthoritativeEvent::ToolCallPlanned {
            call: tool_call_record(),
        },
        AuthoritativeEvent::ToolResultRecorded {
            entry: tool_result_entry("e1", "e0", "call-1", true),
            call_id: ToolCallId::from("call-1"),
            synthesized: false,
        },
    ];
    store
        .append_events(&session_id(), 0, &owner(), events, vec![])
        .await
        .expect("append");

    let calls = store
        .list_tool_calls(&RunId::from("run-1"))
        .await
        .expect("tool calls");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].state, ToolCallState::Failed);
}

#[tokio::test]
async fn atomicity_on_invalid_reference() {
    let store = new_session_with_lease().await;
    // ToolCallPlanned references a run inserted later in the same batch: the
    // FK fires immediately, so the whole transaction must roll back.
    let events = vec![
        AuthoritativeEvent::ToolCallPlanned {
            call: tool_call_record(),
        },
        AuthoritativeEvent::RunStarted {
            run: run_record(RunState::Running),
        },
    ];
    let result = store
        .append_events(&session_id(), 0, &owner(), events, vec![])
        .await;
    assert!(result.is_err());

    let session = store.get_session(&session_id()).await.expect("session");
    assert_eq!(session.unwrap().current_revision, 0);
    assert_eq!(store.raw_scalar("SELECT COUNT(*) FROM session_events"), 0);
    assert_eq!(store.raw_scalar("SELECT COUNT(*) FROM tool_calls"), 0);
}

#[tokio::test]
async fn steer_queued_and_applied_lifecycle() {
    let store = new_session_with_lease().await;
    let steer = SteerRecord {
        steer_id: "steer-1".to_string(),
        session_id: session_id(),
        content: "redirect".to_string(),
        state: SteerState::Queued,
        received_at_unix: 5,
    };
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![
                AuthoritativeEvent::SteerQueued { steer },
                AuthoritativeEvent::SteerApplied {
                    steer_id: "steer-1".to_string(),
                    entry: user_entry("e1", None),
                },
            ],
            vec![],
        )
        .await
        .expect("append");
    let steers = store.list_steers(&session_id()).await.expect("steers");
    assert_eq!(steers.len(), 1);
    assert_eq!(
        steers[0].state,
        SteerState::Applied {
            entry_id: EntryId::from("e1")
        }
    );
}
