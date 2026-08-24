use kaynine_core::budget::BudgetPolicy;
use kaynine_core::error::KaynineError;
use kaynine_core::ids::{BranchId, ModelId, SessionId};
use kaynine_core::message::{ContentBlock, FinishReason, Message};
use kaynine_core::provider::{ModelCapabilities, ProviderEvent, ReasoningLevel};
use kaynine_core::store::{CreateSessionRequest, RunState, SessionStore, ToolCallState};
use kaynine_core::testing::{FakeCredentialProvider, FakeProvider, FakeTokenCounter, ScriptedTool};
use kaynine_core::tool::Tool;
use kaynine_runtime::{AgentRuntime, CancelOutcome, CancelRequest, StartRunRequest};
use kaynine_store::sqlite::SqliteStore;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

fn caps() -> ModelCapabilities {
    ModelCapabilities {
        context_tokens: 200_000,
        max_output_tokens: 8_192,
        supports_tools: true,
        supports_images: true,
        supports_reasoning: true,
    }
}

struct TempDb(PathBuf);

impl Drop for TempDb {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", self.0.display(), suffix));
        }
    }
}

fn session_id() -> SessionId {
    SessionId::from("session-1")
}

fn main_branch_id() -> BranchId {
    BranchId::from("session-1_branch_main")
}

async fn setup() -> (AgentRuntime, Arc<SqliteStore>, SessionId, TempDb) {
    let path =
        std::env::temp_dir().join(format!("kaynine-runtime-test-{}.db", uuid::Uuid::new_v4()));
    let store = Arc::new(SqliteStore::open(&path).expect("open store"));
    let runtime = AgentRuntime::new(store.clone());
    let sid = session_id();
    runtime
        .create_session(CreateSessionRequest {
            command: None,
            session_id: sid.clone(),
            definition_id: "defs/agent".to_string(),
            definition_version: 1,
            default_model: ModelId::from("model-1"),
            metadata: serde_json::json!({}),
        })
        .await
        .expect("create session");
    (runtime, store, sid, TempDb(path))
}

fn text_events(text: &str) -> Vec<ProviderEvent> {
    vec![
        ProviderEvent::ResponseStarted,
        ProviderEvent::TextDelta {
            block: 0,
            text: text.into(),
        },
        ProviderEvent::ResponseCompleted {
            finish_reason: FinishReason::Stop,
        },
    ]
}

fn tool_call_events(calls: &[(&str, &str, &str)]) -> Vec<ProviderEvent> {
    let mut events = vec![ProviderEvent::ResponseStarted];
    for (i, (id, name, args)) in calls.iter().enumerate() {
        events.push(ProviderEvent::ToolCallStarted {
            block: i as u32,
            id: (*id).into(),
            name: (*name).into(),
        });
        events.push(ProviderEvent::ToolCallArgumentsDelta {
            block: i as u32,
            json: (*args).into(),
        });
    }
    events.push(ProviderEvent::ResponseCompleted {
        finish_reason: FinishReason::Stop,
    });
    events
}

#[allow(clippy::too_many_arguments)]
fn start_request(provider: Arc<FakeProvider>, tools: Vec<Arc<dyn Tool>>) -> StartRunRequest {
    StartRunRequest {
        command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
        session_id: session_id(),
        branch_id: main_branch_id(),
        content: vec![ContentBlock::Text {
            text: "hello".to_string(),
        }],
        model_override: None,
        reasoning_override: None,
        capabilities: caps(),
        system_prompt: String::new(),
        provider,
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools,
        budget: BudgetPolicy::default(),
        max_turns: Some(4),
    }
}

async fn wait_until_idle(
    runtime: &AgentRuntime,
    sid: &SessionId,
    min_revision: u64,
) -> kaynine_runtime::SessionSnapshot {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = runtime.get_snapshot(sid).await.expect("snapshot");
        if snapshot.active_run.is_none() && snapshot.current_revision >= min_revision {
            return snapshot;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run did not settle; revision = {}",
            snapshot.current_revision
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn full_text_run_persists_and_broadcasts() {
    let (runtime, store, sid, _db) = setup().await;
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(text_events("hi there"));

    let accepted = runtime
        .start_run(start_request(provider, vec![]))
        .await
        .expect("start_run accepted");

    // Events: UserMessageAccepted, RunStarted, TurnStarted,
    // AssistantMessagePersisted, TurnCompleted, RunTerminal.
    let snapshot = wait_until_idle(&runtime, &sid, 6).await;
    assert_eq!(snapshot.current_revision, 6);
    let chain = &snapshot.chains[&main_branch_id()];
    assert_eq!(chain.len(), 2);
    assert_eq!(chain[0].entry_id, accepted.user_entry_id);
    assert!(matches!(&chain[0].message, Message::User { .. }));
    assert!(matches!(&chain[1].message, Message::Assistant { .. }));

    let run = store
        .get_run(&accepted.run_id)
        .await
        .unwrap()
        .expect("run row");
    assert_eq!(run.state, RunState::Completed);
    assert_eq!(run.model, ModelId::from("model-1"));
    assert_eq!(run.reasoning, ReasoningLevel::Off);
    assert!(run.started_at_unix > 0, "store stamps started_at clock");
    assert_eq!(run.branch_id, main_branch_id());

    // Head must be the assistant entry and the session revision must agree.
    let branch = &snapshot.branches[0];
    assert_eq!(branch.head_entry_id.as_ref(), Some(&chain[1].entry_id));
    let session = store.get_session(&sid).await.unwrap().unwrap();
    assert_eq!(session.current_revision, snapshot.current_revision);
}

#[tokio::test]
async fn tool_run_persists_planned_and_results() {
    let (runtime, store, sid, _db) = setup().await;
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(tool_call_events(&[("call-1", "echo", "{\"a\":1}")]));
    provider.push_events(text_events("done"));

    let accepted = runtime
        .start_run(start_request(
            provider,
            vec![Arc::new(ScriptedTool::echo("echo"))],
        ))
        .await
        .expect("start_run accepted");

    // Events: user, run_started, turn1(turn_started/asst/turn_completed),
    // tool_call_planned, tool_result_recorded, turn2(turn_started/asst/
    // turn_completed), run_terminal = 11 revisions.
    let snapshot = wait_until_idle(&runtime, &sid, 11).await;
    assert_eq!(snapshot.current_revision, 11);

    let chain = &snapshot.chains[&main_branch_id()];
    assert_eq!(
        chain.len(),
        4,
        "user, assistant(toolcall), toolresult, assistant"
    );
    assert!(matches!(&chain[2].message, Message::ToolResult { .. }));

    let calls = store.list_tool_calls(&accepted.run_id).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].state, ToolCallState::Succeeded);
    assert_eq!(calls[0].name, "echo");
    assert_eq!(calls[0].turn, 1);

    let run = store.get_run(&accepted.run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Completed);
}

#[tokio::test]
async fn second_run_rejected_while_active() {
    let (runtime, _store, sid, _db) = setup().await;
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_hang();

    let accepted = runtime
        .start_run(start_request(provider.clone(), vec![]))
        .await
        .expect("first run accepted");

    let second = runtime.start_run(start_request(provider, vec![])).await;
    assert_eq!(second.unwrap_err(), KaynineError::RunAlreadyActive);

    let cancel = runtime
        .cancel(CancelRequest {
            command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
            session_id: sid.clone(),
            run_id: accepted.run_id.clone(),
        })
        .await
        .expect("cancel");
    assert!(matches!(cancel, CancelOutcome::Cancelled { .. }));

    let snapshot = wait_until_idle(&runtime, &sid, 4).await;
    assert_eq!(snapshot.current_revision, 4); // user, run_started, turn_started, run_terminal
}

#[tokio::test]
async fn cancel_persists_terminal_and_synthesis() {
    let (runtime, store, sid, _db) = setup().await;
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(tool_call_events(&[("call-1", "slow", "{}")]));

    let accepted = runtime
        .start_run(start_request(
            provider,
            vec![Arc::new(ScriptedTool::cancel_aware_sleep(
                "slow",
                Duration::from_secs(30),
            ))],
        ))
        .await
        .expect("start_run accepted");

    tokio::time::sleep(Duration::from_millis(100)).await;
    let outcome = runtime
        .cancel(CancelRequest {
            command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
            session_id: sid.clone(),
            run_id: accepted.run_id.clone(),
        })
        .await
        .expect("cancel");
    assert!(matches!(outcome, CancelOutcome::Cancelled { .. }));

    // user, run_started, turn, assistant(toolcall), turn_completed, planned,
    // synthesized tool result, run_terminal = 8 revisions.
    let snapshot = wait_until_idle(&runtime, &sid, 8).await;
    assert_eq!(snapshot.current_revision, 8);

    let run = store.get_run(&accepted.run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Cancelled);

    let chain = &snapshot.chains[&main_branch_id()];
    let synthesized = chain
        .iter()
        .find_map(|entry| match &entry.message {
            Message::ToolResult { results } => Some(results.clone()),
            _ => None,
        })
        .expect("synthesized tool result persisted");
    assert_eq!(synthesized.len(), 1);
    assert!(synthesized[0].is_error);

    // Cancelling again is domain-idempotent: already terminal.
    let again = runtime
        .cancel(CancelRequest {
            command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
            session_id: sid.clone(),
            run_id: accepted.run_id.clone(),
        })
        .await
        .expect("second cancel");
    assert_eq!(
        again,
        CancelOutcome::AlreadyTerminal {
            state: RunState::Cancelled
        }
    );
}

#[tokio::test]
async fn get_run_returns_state() {
    let (runtime, store, sid, _db) = setup().await;
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(text_events("ok"));
    let accepted = runtime
        .start_run(start_request(provider, vec![]))
        .await
        .unwrap();
    wait_until_idle(&runtime, &sid, 6).await;

    let run = store.get_run(&accepted.run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Completed);
    assert!(store
        .get_run(&kaynine_core::ids::RunId::from("missing"))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn snapshot_reflects_store_truth() {
    let (runtime, store, sid, _db) = setup().await;
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(text_events("ok"));
    runtime
        .start_run(start_request(provider, vec![]))
        .await
        .unwrap();
    let snapshot = wait_until_idle(&runtime, &sid, 6).await;

    let session = store.get_session(&sid).await.unwrap().unwrap();
    assert_eq!(snapshot.session, session);
    assert_eq!(snapshot.current_revision, session.current_revision);

    let branches = store.list_branches(&sid).await.unwrap();
    assert_eq!(snapshot.branches, branches);
    let store_chain = store
        .load_chain(branches[0].head_entry_id.as_ref().unwrap())
        .await
        .unwrap();
    assert_eq!(snapshot.chains[&main_branch_id()], store_chain);
    assert!(snapshot.unapplied_steers.is_empty());
    // RunStarted, TurnStarted, TextDelta, TurnCompleted, RunCompleted.
    assert_eq!(snapshot.last_run_seq, Some(5));
}

#[tokio::test]
async fn image_content_rejected_until_blob_upload_exists() {
    let (runtime, _store, _sid, _db) = setup().await;
    let provider = Arc::new(FakeProvider::new(caps()));
    let mut request = start_request(provider, vec![]);
    request.content.push(ContentBlock::Image {
        media_type: "image/png".to_string(),
        data: kaynine_core::message::BinaryRef {
            sha256: "abc".to_string(),
            byte_len: 3,
        },
    });
    let error = runtime.start_run(request).await.unwrap_err();
    assert_eq!(error, KaynineError::InvalidRequest);
}
