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

fn main_branch_id() -> BranchId {
    BranchId::from("session-1_branch_main")
}

fn user_entry(id: &str, parent: Option<&str>) -> EntryRecord {
    user_entry_on(id, parent, main_branch_id())
}

fn user_entry_on(id: &str, parent: Option<&str>, branch: BranchId) -> EntryRecord {
    EntryRecord {
        entry_id: EntryId::from(id),
        parent_entry_id: parent.map(EntryId::from),
        branch_id: branch,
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

fn tool_result_entry(id: &str, parent: Option<&str>, call_id: &str, is_error: bool) -> EntryRecord {
    EntryRecord {
        entry_id: EntryId::from(id),
        parent_entry_id: parent.map(EntryId::from),
        branch_id: main_branch_id(),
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
async fn user_version_is_two_and_migrate_idempotent() {
    let (store, path) = fresh_store().await;
    store.migrate().await.expect("second migrate");
    assert_eq!(store.raw_scalar("PRAGMA user_version"), 2);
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
            entry: tool_result_entry("e1", None, "call-1", true),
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

// ---------- Task 5: writer lease ----------

#[tokio::test]
async fn first_acquire_returns_generation_one() {
    let (store, path) = fresh_store().await;
    store
        .create_session(create_request())
        .await
        .expect("create");
    let lease = store
        .acquire_lease(&session_id(), "owner-a", 60)
        .await
        .expect("acquire");
    assert_eq!(
        lease,
        LeaseOwner {
            owner_id: "owner-a".to_string(),
            generation: 1,
        }
    );
    cleanup(&path);
}

#[tokio::test]
async fn second_owner_acquire_while_held_returns_session_busy() {
    let (store, path) = fresh_store().await;
    store
        .create_session(create_request())
        .await
        .expect("create");
    store
        .acquire_lease(&session_id(), "owner-a", 60)
        .await
        .expect("acquire");
    let result = store.acquire_lease(&session_id(), "owner-b", 60).await;
    assert_eq!(result.unwrap_err(), KaynineError::SessionBusy);
    cleanup(&path);
}

#[tokio::test]
async fn takeover_after_expiry_increments_generation() {
    let (store, path) = fresh_store().await;
    store
        .create_session(create_request())
        .await
        .expect("create");
    let original = store
        .acquire_lease(&session_id(), "owner-a", 60)
        .await
        .expect("acquire");
    store.raw_exec("UPDATE writer_leases SET expires_at_unix = 0");
    let takeover = store
        .acquire_lease(&session_id(), "owner-b", 60)
        .await
        .expect("takeover");
    assert_eq!(
        takeover,
        LeaseOwner {
            owner_id: "owner-b".to_string(),
            generation: 2,
        }
    );
    let renewed = store
        .renew_lease(&session_id(), &original, 60)
        .await
        .expect("renew call");
    assert!(!renewed);
    cleanup(&path);
}

#[tokio::test]
async fn renew_extends_and_release_allows_reacquire() {
    let (store, path) = fresh_store().await;
    store
        .create_session(create_request())
        .await
        .expect("create");
    let lease = store
        .acquire_lease(&session_id(), "owner-a", 60)
        .await
        .expect("acquire");
    assert!(store
        .renew_lease(&session_id(), &lease, 60)
        .await
        .expect("renew"));
    store
        .release_lease(&session_id(), &lease)
        .await
        .expect("release");
    // release deletes the lease row, so the next acquire starts a fresh lease
    // at generation 1 rather than continuing the generation counter.
    let reacquired = store
        .acquire_lease(&session_id(), "owner-b", 60)
        .await
        .expect("reacquire");
    assert_eq!(
        reacquired,
        LeaseOwner {
            owner_id: "owner-b".to_string(),
            generation: 1,
        }
    );
    cleanup(&path);
}

// ---------- Task 6: recovery transaction ----------

fn tool_call_with(call_id: &str) -> ToolCallRecord {
    ToolCallRecord {
        call_id: ToolCallId::from(call_id),
        run_id: RunId::from("run-1"),
        turn: 1,
        name: "bash".to_string(),
        arguments: serde_json::json!({}),
        state: ToolCallState::Planned,
    }
}

fn assistant_with_call(id: &str, call_id: &str, parent: Option<&str>) -> EntryRecord {
    EntryRecord {
        entry_id: EntryId::from(id),
        parent_entry_id: parent.map(EntryId::from),
        branch_id: main_branch_id(),
        message: Message::Assistant {
            blocks: vec![kaynine_core::message::ContentBlock::ToolCall {
                id: ToolCallId::from(call_id),
                name: "bash".to_string(),
                arguments: serde_json::json!({}),
            }],
            finish_reason: kaynine_core::message::FinishReason::Stop,
            truncated: false,
        },
    }
}

fn queued_steer(steer_id: &str) -> SteerRecord {
    SteerRecord {
        steer_id: steer_id.to_string(),
        session_id: session_id(),
        content: "redirect".to_string(),
        state: SteerState::Queued,
        received_at_unix: 5,
    }
}

/// Crash scene: running run with two planned tool calls (call-2 flipped to
/// Executing to simulate an in-flight tool), a waiting approval on call-3
/// (which is also a planned tool call), and one queued steer.
async fn crash_scene_store() -> (TempStore, u64) {
    let store = new_session_with_lease().await;
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![AuthoritativeEvent::UserMessageAccepted {
                entry: user_entry("e0", None),
            }],
            vec![],
        )
        .await
        .expect("append user message");
    store
        .append_events(
            &session_id(),
            1,
            &owner(),
            vec![
                AuthoritativeEvent::RunStarted {
                    run: run_record(RunState::Running),
                },
                AuthoritativeEvent::ToolCallPlanned {
                    call: tool_call_with("call-1"),
                },
                AuthoritativeEvent::ToolCallPlanned {
                    call: tool_call_with("call-2"),
                },
                AuthoritativeEvent::ToolCallPlanned {
                    call: tool_call_with("call-3"),
                },
                AuthoritativeEvent::ApprovalRequested {
                    call_id: ToolCallId::from("call-3"),
                    deadline_unix: 4_102_444_800,
                },
                AuthoritativeEvent::SteerQueued {
                    steer: queued_steer("steer-1"),
                },
            ],
            vec![],
        )
        .await
        .expect("append crash scene");
    // No event sets a call to Executing (the runtime would do it right before
    // dispatching); flip the projection directly to simulate mid-execution.
    store.raw_exec("UPDATE tool_calls SET state = 'Executing' WHERE call_id = 'call-2'");
    let current = store
        .get_session(&session_id())
        .await
        .expect("session")
        .unwrap()
        .current_revision;
    (store, current)
}

#[tokio::test]
async fn recovery_interrupts_running_run_and_closes_tool_calls() {
    let (store, current) = crash_scene_store().await;
    let report = store
        .recover_session(&session_id(), &owner())
        .await
        .expect("recover");
    assert_eq!(report.session_id, session_id());
    assert_eq!(report.interrupted_runs, vec![RunId::from("run-1")]);
    assert_eq!(report.cancelled_calls, vec![ToolCallId::from("call-1")]);
    assert_eq!(report.in_doubt_calls, vec![ToolCallId::from("call-2")]);
    assert_eq!(report.expired_approvals, vec![ToolCallId::from("call-3")]);
    // Approval call-3 gets exactly one result (from approval expiry), plus the
    // cancelled and in-doubt calls: three synthesized results in call order.
    assert_eq!(
        report.synthesized_results,
        vec![
            ToolCallId::from("call-1"),
            ToolCallId::from("call-2"),
            ToolCallId::from("call-3"),
        ]
    );
    assert_eq!(report.unapplied_steers, vec!["steer-1".to_string()]);
    assert_eq!(report.new_revision, current + 4);

    assert_eq!(
        store.raw_string("SELECT state FROM runs WHERE run_id = 'run-1'"),
        "Interrupted"
    );
    assert_eq!(
        store.raw_string("SELECT state FROM tool_calls WHERE call_id = 'call-1'"),
        "CancelledBySystem"
    );
    assert_eq!(
        store.raw_string("SELECT state FROM tool_calls WHERE call_id = 'call-2'"),
        "InDoubt"
    );
    assert_eq!(
        store.raw_string("SELECT state FROM approval_records WHERE call_id = 'call-3'"),
        "expired"
    );
    assert_eq!(
        store.raw_string("SELECT state FROM queued_inputs WHERE steer_id = 'steer-1'"),
        "\"Unapplied\""
    );

    // Synthesized entries exist, are chained onto the branch, and moved the
    // head (e0 -> r1 -> r2 -> r3).
    let branches = store.list_branches(&session_id()).await.expect("branches");
    let head = branches[0].head_entry_id.clone().expect("head");
    let chain = store.load_chain(&head).await.expect("chain");
    assert_eq!(chain.len(), 4);
    assert_eq!(chain[0].entry_id, EntryId::from("e0"));
    for entry in &chain[1..] {
        assert!(matches!(entry.message, Message::ToolResult { .. }));
    }
    let session = store
        .get_session(&session_id())
        .await
        .expect("session")
        .unwrap();
    assert_eq!(session.current_revision, report.new_revision);
}

#[tokio::test]
async fn recovery_is_idempotent() {
    let (store, _) = crash_scene_store().await;
    let first = store
        .recover_session(&session_id(), &owner())
        .await
        .expect("first recover");
    let entries_before = store.raw_scalar("SELECT COUNT(*) FROM entries");
    let events_before = store.raw_scalar("SELECT COUNT(*) FROM session_events");

    let second = store
        .recover_session(&session_id(), &owner())
        .await
        .expect("second recover");
    assert_eq!(second.new_revision, first.new_revision);
    assert!(second.interrupted_runs.is_empty());
    assert!(second.expired_approvals.is_empty());
    assert!(second.in_doubt_calls.is_empty());
    assert!(second.cancelled_calls.is_empty());
    assert!(second.synthesized_results.is_empty());
    assert!(second.unapplied_steers.is_empty());
    assert_eq!(
        store.raw_scalar("SELECT COUNT(*) FROM entries"),
        entries_before
    );
    assert_eq!(
        store.raw_scalar("SELECT COUNT(*) FROM session_events"),
        events_before
    );
}

#[tokio::test]
async fn recovery_without_lease_holder_fails() {
    let (store, _) = crash_scene_store().await;
    let wrong = LeaseOwner {
        owner_id: "owner-b".to_string(),
        generation: 1,
    };
    let result = store.recover_session(&session_id(), &wrong).await;
    assert_eq!(result.unwrap_err(), KaynineError::SessionBusy);

    let missing = store
        .recover_session(&SessionId::from("missing"), &owner())
        .await;
    assert_eq!(missing.unwrap_err(), KaynineError::SessionNotFound);
}

#[tokio::test]
async fn recovery_on_clean_session_is_noop() {
    let store = new_session_with_lease().await;
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![AuthoritativeEvent::UserMessageAccepted {
                entry: user_entry("e1", None),
            }],
            vec![],
        )
        .await
        .expect("append");
    let report = store
        .recover_session(&session_id(), &owner())
        .await
        .expect("recover");
    assert_eq!(report.new_revision, 1);
    assert!(report.interrupted_runs.is_empty());
    assert!(report.expired_approvals.is_empty());
    assert!(report.in_doubt_calls.is_empty());
    assert!(report.cancelled_calls.is_empty());
    assert!(report.synthesized_results.is_empty());
    assert!(report.unapplied_steers.is_empty());
}

#[tokio::test]
async fn recovery_closes_dangling_tool_call_in_chain() {
    let store = new_session_with_lease().await;
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![
                AuthoritativeEvent::UserMessageAccepted {
                    entry: user_entry("e0", None),
                },
                AuthoritativeEvent::AssistantMessagePersisted {
                    entry: assistant_with_call("a1", "call-1", Some("e0")),
                },
                AuthoritativeEvent::RunStarted {
                    run: run_record(RunState::Running),
                },
                AuthoritativeEvent::ToolCallPlanned {
                    call: tool_call_with("call-1"),
                },
            ],
            vec![],
        )
        .await
        .expect("append");
    store.raw_exec("UPDATE tool_calls SET state = 'Executing' WHERE call_id = 'call-1'");

    // Before recovery the chain is dangling: the assistant issued a tool call
    // that never got a result.
    let chain = store.load_chain(&EntryId::from("a1")).await.expect("chain");
    let messages: Vec<Message> = chain.iter().map(|e| e.message.clone()).collect();
    assert!(kaynine_core::chain::project_and_validate(&messages).is_err());

    let report = store
        .recover_session(&session_id(), &owner())
        .await
        .expect("recover");
    assert_eq!(report.in_doubt_calls, vec![ToolCallId::from("call-1")]);

    let branches = store.list_branches(&session_id()).await.expect("branches");
    let head = branches[0].head_entry_id.clone().expect("head");
    let chain = store.load_chain(&head).await.expect("chain");
    let messages: Vec<Message> = chain.iter().map(|e| e.message.clone()).collect();
    assert!(kaynine_core::chain::project_and_validate(&messages).is_ok());
}

#[tokio::test]
async fn recovered_multi_call_chain_validates() {
    // Crash scene with an assistant carrying TWO tool calls: recovery
    // synthesizes one ToolResult entry per call, so the chain is
    // [user, assistant(c1,c2), toolresult(c1), toolresult(c2)] — which must
    // pass project_and_validate as one logical batch (spec §6.3).
    let store = new_session_with_lease().await;
    let assistant_two_calls = EntryRecord {
        entry_id: EntryId::from("a1"),
        parent_entry_id: Some(EntryId::from("e0")),
        branch_id: main_branch_id(),
        message: Message::Assistant {
            blocks: vec![
                kaynine_core::message::ContentBlock::ToolCall {
                    id: ToolCallId::from("call-1"),
                    name: "bash".to_string(),
                    arguments: serde_json::json!({}),
                },
                kaynine_core::message::ContentBlock::ToolCall {
                    id: ToolCallId::from("call-2"),
                    name: "bash".to_string(),
                    arguments: serde_json::json!({}),
                },
            ],
            finish_reason: kaynine_core::message::FinishReason::Stop,
            truncated: false,
        },
    };
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![
                AuthoritativeEvent::UserMessageAccepted {
                    entry: user_entry("e0", None),
                },
                AuthoritativeEvent::AssistantMessagePersisted {
                    entry: assistant_two_calls,
                },
                AuthoritativeEvent::RunStarted {
                    run: run_record(RunState::Running),
                },
                AuthoritativeEvent::ToolCallPlanned {
                    call: tool_call_with("call-1"),
                },
                AuthoritativeEvent::ToolCallPlanned {
                    call: tool_call_with("call-2"),
                },
            ],
            vec![],
        )
        .await
        .expect("append");
    store.raw_exec("UPDATE tool_calls SET state = 'Executing' WHERE call_id = 'call-2'");

    let report = store
        .recover_session(&session_id(), &owner())
        .await
        .expect("recover");
    assert_eq!(
        report.synthesized_results,
        vec![ToolCallId::from("call-1"), ToolCallId::from("call-2")]
    );

    let branches = store.list_branches(&session_id()).await.expect("branches");
    let head = branches[0].head_entry_id.clone().expect("head");
    let chain = store.load_chain(&head).await.expect("chain");
    assert_eq!(chain.len(), 4);
    let messages: Vec<Message> = chain.iter().map(|e| e.message.clone()).collect();
    assert!(kaynine_core::chain::project_and_validate(&messages).is_ok());
}

// ---------- Task 4: command idempotency, blobs, fork ----------

#[tokio::test]
async fn command_idempotency_duplicate_and_conflict() {
    let (store, path) = fresh_store().await;
    let command = CommandRecord {
        command_id: "cmd-1".to_string(),
        kind: "create_session".to_string(),
        request_hash: "hash-a".to_string(),
        result: None,
    };
    assert_eq!(
        store.record_command(command.clone()).await.expect("record"),
        CommandOutcome::Accepted
    );
    assert_eq!(
        store.record_command(command.clone()).await.expect("record"),
        CommandOutcome::Accepted
    );
    store
        .complete_command("cmd-1", serde_json::json!({"ok": true}))
        .await
        .expect("complete");
    match store.record_command(command.clone()).await.expect("record") {
        CommandOutcome::Duplicate(record) => {
            assert_eq!(record.result, Some(serde_json::json!({"ok": true})));
        }
        other => panic!("expected duplicate, got {other:?}"),
    }

    let conflicting = CommandRecord {
        command_id: "cmd-1".to_string(),
        kind: "fork_branch".to_string(),
        request_hash: "hash-a".to_string(),
        result: None,
    };
    assert_eq!(
        store.record_command(conflicting).await.expect("record"),
        CommandOutcome::Conflict
    );
    let conflicting = CommandRecord {
        command_id: "cmd-1".to_string(),
        kind: "create_session".to_string(),
        request_hash: "hash-b".to_string(),
        result: None,
    };
    assert_eq!(
        store.record_command(conflicting).await.expect("record"),
        CommandOutcome::Conflict
    );
    cleanup(&path);
}

#[tokio::test]
async fn blob_dedup_and_load() {
    let store = new_session_with_lease().await;
    let reference = BinaryRef {
        sha256: "abc123".to_string(),
        byte_len: 5,
    };
    let bytes = b"hello".to_vec();
    let events = vec![AuthoritativeEvent::UserMessageAccepted {
        entry: EntryRecord {
            entry_id: EntryId::from("e1"),
            parent_entry_id: None,
            branch_id: main_branch_id(),
            message: Message::User {
                blocks: vec![kaynine_core::message::ContentBlock::Image {
                    media_type: "image/png".to_string(),
                    data: reference.clone(),
                }],
            },
        },
    }];
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            events,
            vec![(reference.clone(), bytes.clone())],
        )
        .await
        .expect("append");
    assert_eq!(store.raw_scalar("SELECT COUNT(*) FROM blobs"), 1);

    let events = vec![AuthoritativeEvent::UserMessageAccepted {
        entry: user_entry("e2", Some("e1")),
    }];
    store
        .append_events(
            &session_id(),
            1,
            &owner(),
            events,
            vec![(reference.clone(), bytes.clone())],
        )
        .await
        .expect("append");
    assert_eq!(store.raw_scalar("SELECT COUNT(*) FROM blobs"), 1);

    let loaded = store.load_blob("abc123").await.expect("load");
    assert_eq!(loaded, Some(bytes));
    let missing = store.load_blob("missing").await.expect("load");
    assert_eq!(missing, None);
}

fn fork_request(expected_revision: u64, from_entry: &str, new_branch: &str) -> ForkRequest {
    ForkRequest {
        command: None,
        session_id: session_id(),
        from_branch_id: BranchId::from("session-1_branch_main"),
        from_entry_id: EntryId::from(from_entry),
        new_branch_id: BranchId::from(new_branch),
        expected_revision,
        owner: owner(),
    }
}

async fn store_with_chain() -> TempStore {
    let store = new_session_with_lease().await;
    let events = vec![
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e1", None),
        },
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e2", Some("e1")),
        },
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e3", Some("e2")),
        },
    ];
    store
        .append_events(&session_id(), 0, &owner(), events, vec![])
        .await
        .expect("append");
    store
}

#[tokio::test]
async fn fork_to_ancestor_entry_succeeds() {
    let store = store_with_chain().await;
    let outcome = store
        .fork_branch(fork_request(3, "e2", "branch-fork-1"))
        .await
        .expect("fork");
    match outcome {
        ForkOutcome::Forked {
            branch,
            new_revision,
        } => {
            assert_eq!(branch.branch_id, BranchId::from("branch-fork-1"));
            assert_eq!(branch.head_entry_id, Some(EntryId::from("e2")));
            assert!(!branch.needs_compaction);
            assert_eq!(new_revision, 4);
        }
        other => panic!("expected forked, got {other:?}"),
    }
    let branches = store.list_branches(&session_id()).await.expect("branches");
    assert_eq!(branches.len(), 2);
    let fork = branches
        .iter()
        .find(|b| b.branch_id == BranchId::from("branch-fork-1"))
        .expect("fork branch");
    assert_eq!(fork.head_entry_id, Some(EntryId::from("e2")));
    assert_eq!(store.raw_scalar("SELECT COUNT(*) FROM session_events"), 4);
}

#[tokio::test]
async fn fork_rejects_non_ancestor() {
    let store = store_with_chain().await;
    let outcome = store
        .fork_branch(fork_request(3, "ghost-entry", "branch-fork-1"))
        .await
        .expect("no error");
    assert_eq!(outcome, ForkOutcome::NotAncestorOfHead);
    assert_eq!(
        store
            .get_session(&session_id())
            .await
            .unwrap()
            .unwrap()
            .current_revision,
        3
    );
}

#[tokio::test]
async fn fork_rejects_active_run() {
    let store = new_session_with_lease().await;
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![AuthoritativeEvent::RunStarted {
                run: run_record(RunState::Running),
            }],
            vec![],
        )
        .await
        .expect("append");
    let outcome = store
        .fork_branch(fork_request(1, "e0", "branch-fork-1"))
        .await
        .expect("no error");
    assert_eq!(outcome, ForkOutcome::SessionBusy);
}

#[tokio::test]
async fn fork_needs_compaction_when_summary_invalidated() {
    let store = store_with_chain().await;
    let summary = SummaryRecord {
        summary_id: "summary-1".to_string(),
        branch_id: BranchId::from("session-1_branch_main"),
        covered_until_entry: EntryId::from("e3"),
        text: "summary".to_string(),
        source_hash: "hash".to_string(),
        provider: ProviderId::from("anthropic"),
        model: ModelId::from("model-1"),
        prompt_version: "v1".to_string(),
        usage: Usage {
            input_tokens: 1,
            output_tokens: 1,
            cached_input_tokens: None,
        },
    };
    store
        .append_events(
            &session_id(),
            3,
            &owner(),
            vec![AuthoritativeEvent::SummaryCheckpoint { summary }],
            vec![],
        )
        .await
        .expect("append");

    let outcome = store
        .fork_branch(fork_request(4, "e2", "branch-fork-1"))
        .await
        .expect("fork");
    match outcome {
        ForkOutcome::Forked { branch, .. } => assert!(branch.needs_compaction),
        other => panic!("expected forked, got {other:?}"),
    }
}

#[tokio::test]
async fn create_session_with_command_is_idempotent() {
    let (store, path) = fresh_store().await;
    let command = CommandRecord {
        command_id: "cmd-create-1".to_string(),
        kind: "create_session".to_string(),
        request_hash: "hash-a".to_string(),
        result: None,
    };
    let mut request = create_request();
    request.command = Some(command.clone());
    let first = store.create_session(request.clone()).await.expect("create");
    let second = store
        .create_session(request)
        .await
        .expect("create duplicate");
    assert_eq!(first, second);
    assert_eq!(store.list_sessions().await.expect("list").len(), 1);

    let mut conflicting = create_request();
    conflicting.command = Some(CommandRecord {
        command_id: "cmd-create-1".to_string(),
        kind: "create_session".to_string(),
        request_hash: "different".to_string(),
        result: None,
    });
    let result = store.create_session(conflicting).await;
    assert_eq!(result.unwrap_err(), KaynineError::IdempotencyConflict);
    cleanup(&path);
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

// ---------- Task 7: conformance additions ----------

#[tokio::test]
async fn event_log_matches_projection() {
    let store = new_session_with_lease().await;
    let events = vec![
        AuthoritativeEvent::UserMessageAccepted {
            entry: user_entry("e1", None),
        },
        AuthoritativeEvent::RunStarted {
            run: run_record(RunState::Running),
        },
        AuthoritativeEvent::ToolCallPlanned {
            call: tool_call_record(),
        },
        AuthoritativeEvent::AssistantMessagePersisted {
            entry: assistant_with_call("a1", "call-1", Some("e1")),
        },
        AuthoritativeEvent::ToolResultRecorded {
            entry: tool_result_entry("r1", Some("a1"), "call-1", false),
            call_id: ToolCallId::from("call-1"),
            synthesized: false,
        },
        AuthoritativeEvent::SteerQueued {
            steer: queued_steer("steer-1"),
        },
        AuthoritativeEvent::SteerApplied {
            steer_id: "steer-1".to_string(),
            entry: user_entry("s1", Some("r1")),
        },
        AuthoritativeEvent::RunTerminal {
            run_id: RunId::from("run-1"),
            state: RunState::Completed,
            failure: None,
        },
    ];
    store
        .append_events(&session_id(), 0, &owner(), events, vec![])
        .await
        .expect("append");

    // Every entry referenced by an entry-carrying event must exist in the
    // entries projection, and vice versa.
    let payloads = store.raw_strings("SELECT payload FROM session_events ORDER BY revision");
    let mut from_events = std::collections::BTreeSet::new();
    for payload in payloads {
        let event: AuthoritativeEvent = serde_json::from_str(&payload).expect("event payload");
        match event {
            AuthoritativeEvent::UserMessageAccepted { entry }
            | AuthoritativeEvent::AssistantMessagePersisted { entry }
            | AuthoritativeEvent::ToolResultRecorded { entry, .. }
            | AuthoritativeEvent::SteerApplied { entry, .. } => {
                from_events.insert(entry.entry_id.0);
            }
            _ => {}
        }
    }
    let from_projection: std::collections::BTreeSet<String> = store
        .raw_strings("SELECT entry_id FROM entries")
        .into_iter()
        .collect();
    assert_eq!(from_events, from_projection);
    assert_eq!(from_events.len(), 4);

    let session = store
        .get_session(&session_id())
        .await
        .expect("session")
        .unwrap();
    assert_eq!(
        session.current_revision,
        store.raw_scalar("SELECT MAX(revision) FROM session_events") as u64
    );
}

#[tokio::test]
async fn blob_atomic_with_first_reference() {
    let store = new_session_with_lease().await;
    let reference = BinaryRef {
        sha256: "deadbeef".to_string(),
        byte_len: 4,
    };
    let bytes = vec![0xde, 0xad, 0xbe, 0xef];
    // Blob bytes and the first entry referencing them commit in one call.
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![AuthoritativeEvent::UserMessageAccepted {
                entry: EntryRecord {
                    entry_id: EntryId::from("img-1"),
                    parent_entry_id: None,
                    branch_id: main_branch_id(),
                    message: Message::User {
                        blocks: vec![kaynine_core::message::ContentBlock::Image {
                            media_type: "image/png".to_string(),
                            data: reference.clone(),
                        }],
                    },
                },
            }],
            vec![(reference.clone(), bytes.clone())],
        )
        .await
        .expect("append with blob");
    assert_eq!(
        store.load_blob("deadbeef").await.expect("load"),
        Some(bytes.clone())
    );

    // A later entry may reference the same content without re-uploading.
    store
        .append_events(
            &session_id(),
            1,
            &owner(),
            vec![AuthoritativeEvent::UserMessageAccepted {
                entry: EntryRecord {
                    entry_id: EntryId::from("img-2"),
                    parent_entry_id: Some(EntryId::from("img-1")),
                    branch_id: main_branch_id(),
                    message: Message::User {
                        blocks: vec![kaynine_core::message::ContentBlock::Image {
                            media_type: "image/png".to_string(),
                            data: reference,
                        }],
                    },
                },
            }],
            vec![],
        )
        .await
        .expect("append without blob");
    assert_eq!(store.raw_scalar("SELECT COUNT(*) FROM blobs"), 1);
    assert_eq!(
        store.load_blob("deadbeef").await.expect("load"),
        Some(bytes)
    );
}

#[tokio::test]
async fn steer_lifecycle_queued_applied_unapplied() {
    // Queued -> Applied on a live session.
    let store = new_session_with_lease().await;
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![
                AuthoritativeEvent::SteerQueued {
                    steer: queued_steer("steer-applied"),
                },
                AuthoritativeEvent::SteerApplied {
                    steer_id: "steer-applied".to_string(),
                    entry: user_entry("e1", None),
                },
                AuthoritativeEvent::SteerQueued {
                    steer: queued_steer("steer-stranded"),
                },
            ],
            vec![],
        )
        .await
        .expect("append");
    // Simulate a crash before the second steer could be applied.
    let report = store
        .recover_session(&session_id(), &owner())
        .await
        .expect("recover");
    assert_eq!(report.unapplied_steers, vec!["steer-stranded".to_string()]);

    let steers = store.list_steers(&session_id()).await.expect("steers");
    let applied = steers
        .iter()
        .find(|s| s.steer_id == "steer-applied")
        .expect("applied steer");
    assert_eq!(
        applied.state,
        SteerState::Applied {
            entry_id: EntryId::from("e1")
        }
    );
    let unapplied = steers
        .iter()
        .find(|s| s.steer_id == "steer-stranded")
        .expect("stranded steer");
    assert_eq!(unapplied.state, SteerState::Unapplied);
}

// ---------- Review fixes: branch-targeted appends, atomic command results ----------

#[tokio::test]
async fn append_after_fork_at_head_does_not_move_source_branch() {
    // Fork taken at the source branch's current head makes both branches
    // share that head; appending to the fork must not drag the source
    // branch's head along (and vice versa).
    let store = new_session_with_lease().await;
    store
        .append_events(
            &session_id(),
            0,
            &owner(),
            vec![AuthoritativeEvent::UserMessageAccepted {
                entry: user_entry("e0", None),
            }],
            vec![],
        )
        .await
        .expect("append e0");

    let outcome = store
        .fork_branch(fork_request(1, "e0", "branch-fork-1"))
        .await
        .expect("fork at head");
    match &outcome {
        ForkOutcome::Forked { branch, .. } => {
            assert_eq!(branch.head_entry_id, Some(EntryId::from("e0")));
        }
        other => panic!("expected forked, got {other:?}"),
    }

    // Append onto the fork branch at the shared head.
    let forked = BranchId::from("branch-fork-1");
    store
        .append_events(
            &session_id(),
            2, // revision after the fork event
            &owner(),
            vec![AuthoritativeEvent::UserMessageAccepted {
                entry: user_entry_on("e1", Some("e0"), forked.clone()),
            }],
            vec![],
        )
        .await
        .expect("append on fork branch");

    let branches = store.list_branches(&session_id()).await.expect("branches");
    let fork = branches
        .iter()
        .find(|b| b.branch_id == forked)
        .expect("fork branch");
    let main = branches
        .iter()
        .find(|b| b.branch_id == main_branch_id())
        .expect("main branch");
    assert_eq!(fork.head_entry_id, Some(EntryId::from("e1")));
    // The source branch keeps its own head.
    assert_eq!(main.head_entry_id, Some(EntryId::from("e0")));
}

#[tokio::test]
async fn create_session_command_result_is_atomic() {
    let (store, path) = fresh_store().await;
    let command = CommandRecord {
        command_id: "cmd-atomic-create".to_string(),
        kind: "create_session".to_string(),
        request_hash: "hash-a".to_string(),
        result: None,
    };
    let mut request = create_request();
    request.command = Some(command.clone());
    let first = store.create_session(request.clone()).await.expect("create");

    // The result row is already populated right after the first call: the
    // command result committed in the same transaction as the session.
    let stored = store
        .raw_strings("SELECT result FROM command_results WHERE command_id = 'cmd-atomic-create'");
    assert_eq!(stored.len(), 1);
    let value: serde_json::Value = serde_json::from_str(&stored[0]).expect("result json");
    let record: kaynine_core::store::SessionRecord =
        serde_json::from_value(value).expect("stored SessionRecord");
    assert_eq!(record, first);

    // Retry replays the stored record instead of failing on "session exists".
    let second = store.create_session(request).await.expect("replay");
    assert_eq!(first, second);
    assert_eq!(store.list_sessions().await.expect("list").len(), 1);
    cleanup(&path);
}

#[tokio::test]
async fn fork_command_result_is_atomic() {
    let store = store_with_chain().await;
    let command = CommandRecord {
        command_id: "cmd-atomic-fork".to_string(),
        kind: "fork_branch".to_string(),
        request_hash: "hash-a".to_string(),
        result: None,
    };
    let mut request = fork_request(3, "e2", "branch-fork-1");
    request.command = Some(command.clone());
    store.fork_branch(request.clone()).await.expect("fork");

    // The fork result committed atomically with the fork itself.
    let stored = store
        .raw_strings("SELECT result FROM command_results WHERE command_id = 'cmd-atomic-fork'");
    assert_eq!(stored.len(), 1);
    let value: serde_json::Value = serde_json::from_str(&stored[0]).expect("result json");
    assert_eq!(value["forked"], serde_json::json!(true));
    assert_eq!(value["branch_id"], serde_json::json!("branch-fork-1"));

    // A retry with the same command id still surfaces as an idempotency
    // conflict (a fork outcome cannot be replayed; the caller re-reads).
    let result = store.fork_branch(request).await;
    assert_eq!(result.unwrap_err(), KaynineError::IdempotencyConflict);
}
