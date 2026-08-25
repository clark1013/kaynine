//! Kaynine headless host demo (SPEC §15 acceptance evidence): create session →
//! streaming tool-call run → shutdown → runtime recovery on the same SQLite
//! db → fork at an intermediate entry → run on the forked branch.

use kaynine::core::budget::BudgetPolicy;
use kaynine::core::event::RealtimeEvent;
use kaynine::core::ids::{BranchId, ModelId, SessionId};
use kaynine::core::message::{ContentBlock, FinishReason};
use kaynine::core::policy::AllowAllPolicy;
use kaynine::core::provider::{ModelCapabilities, ProviderEvent};
use kaynine::core::store::{
    CreateSessionRequest, ForkOutcome, ForkRequest, RunState, SessionStore,
};
use kaynine::core::testing::{
    FakeCredentialProvider, FakeProvider, FakeTokenCounter, ScriptedTool,
};
use kaynine::core::tool::Tool;
use kaynine::runtime::{AgentRuntime, StartRunRequest, SubscriptionItem};
use kaynine::store::sqlite::SqliteStore;
use std::sync::Arc;
use std::time::Duration;

struct EnvCredentials;

#[async_trait::async_trait]
impl kaynine::core::provider::CredentialProvider for EnvCredentials {
    async fn resolve(
        &self,
        _request: kaynine::core::provider::CredentialRequest,
    ) -> Result<kaynine::core::provider::Credentials, kaynine::core::error::CredentialError> {
        let key = std::env::var("KAYNINE_API_KEY")
            .or_else(|_| std::env::var("DEEPSEEK_API_KEY"))
            .unwrap_or_default();
        Ok(kaynine::core::provider::Credentials {
            bearer: if key.is_empty() { None } else { Some(key) },
            headers: Vec::new(),
        })
    }
}

/// Real-API mode (KAYNINE_BASE_URL set): one live streaming run against an
/// OpenAI-compatible endpoint with every realtime event printed to stdout.
async fn real_api_mode() -> Result<(), Box<dyn std::error::Error>> {
    let base = std::env::var("KAYNINE_BASE_URL")?;
    let model = std::env::var("KAYNINE_MODEL").unwrap_or_else(|_| "demo".into());
    let input = std::env::var("KAYNINE_TEST_INPUT")
        .unwrap_or_else(|_| "用一句话介绍你自己".into());
    let keyed = std::env::var("KAYNINE_API_KEY")
        .or_else(|_| std::env::var("DEEPSEEK_API_KEY"))
        .is_ok();
    println!("[real] base={base} model={model} api_key_set={keyed}");

    let db = std::env::temp_dir().join(format!("kaynine-real-{}.db", uuid::Uuid::new_v4()));
    let store = Arc::new(SqliteStore::open(&db)?);
    let runtime = AgentRuntime::new(store.clone());
    let sid = SessionId::from(format!("real-{}", uuid::Uuid::new_v4()));
    runtime
        .create_session(CreateSessionRequest {
            command: None,
            session_id: sid.clone(),
            definition_id: "demo".into(),
            definition_version: 1,
            default_model: ModelId::from(model.clone()),
            metadata: serde_json::json!({}),
        })
        .await?;
    let branches = runtime.list_branches(&sid).await?;
    let branch = branches.first().ok_or("no default branch")?.branch_id.clone();

    // Subscribe BEFORE start_run so no event can be missed.
    let mut subscription = runtime.watch_session(&sid).await?;

    let overrides = serde_json::json!({
        model.clone(): {
            "context_tokens": 128_000,
            "max_output_tokens": 8_192,
            "supports_tools": true,
            "supports_images": false,
            "supports_reasoning": true,
        }
    });
    let provider = Arc::new(
        kaynine::providers::openai_compatible::OpenAiCompatibleProvider::new(
            "openai-compatible",
            &base,
            overrides,
        )?,
    );
    let accepted = runtime
        .start_run(StartRunRequest {
            command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
            session_id: sid.clone(),
            branch_id: branch.clone(),
            content: vec![ContentBlock::Text { text: input }],
            model_override: Some(ModelId::from(model.clone())),
            reasoning_override: None,
            capabilities: ModelCapabilities {
                context_tokens: 128_000,
                max_output_tokens: 8_192,
                supports_tools: true,
                supports_images: false,
                supports_reasoning: true,
            },
            system_prompt: "你是 kaynine 的真实 API 测试助手".into(),
            provider: provider.clone(),
            token_counter: provider,
            credentials: Arc::new(EnvCredentials),
            tools: Vec::new(),
            budget: BudgetPolicy::default(),
            max_turns: Some(8),
            policy: Arc::new(AllowAllPolicy),
            approval_timeout: None,
            prompt: None,
            compaction: None,
            compaction_selector: None,
        })
        .await?;
    println!("[real] run {} accepted", accepted.run_id);

    let mut streamed = String::new();
    let mut text_delta_count = 0usize;
    let outcome = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            match subscription.next().await {
                Some(SubscriptionItem::Snapshot(_)) => println!("[event] Snapshot"),
                Some(SubscriptionItem::ResyncRequired) => println!("[event] ResyncRequired"),
                Some(SubscriptionItem::Event(envelope)) => match &envelope.payload {
                    RealtimeEvent::RunStarted => println!("[event] RunStarted rev={}", envelope.revision),
                    RealtimeEvent::TurnStarted { turn } => println!("[event] TurnStarted turn={turn}"),
                    RealtimeEvent::TextDelta { text, .. } => {
                        text_delta_count += 1;
                        streamed.push_str(text);
                    }
                    RealtimeEvent::ReasoningDelta { .. } => {}
                    RealtimeEvent::UsageUpdated { usage } => println!(
                        "[event] UsageUpdated in={} out={}",
                        usage.input_tokens, usage.output_tokens
                    ),
                    RealtimeEvent::TurnCompleted { finish_reason } => {
                        println!("[event] TurnCompleted finish={finish_reason:?}")
                    }
                    RealtimeEvent::RunCompleted => return Ok::<(), String>(()),
                    RealtimeEvent::RunFailed { reason } => return Err(format!("{reason:?}")),
                    RealtimeEvent::RunCancelled => return Err("run cancelled".into()),
                    _ => {}
                },
                None => return Err("subscription closed".into()),
            }
        }
    })
    .await;
    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(reason)) => return Err(format!("RunFailed: {reason}").into()),
        Err(_) => return Err("timeout (120s) waiting for run terminal".into()),
    }
    println!("[real] TextDelta x{text_delta_count}: {streamed}");
    let snapshot = runtime.get_snapshot(&sid).await?;
    println!(
        "[real] final revision={}, chain.len()={}",
        snapshot.current_revision,
        snapshot.chains[&branch].len()
    );
    runtime.shutdown(Duration::from_secs(2)).await?;
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", db.display()));
    }
    println!("REAL RUN OK");
    Ok(())
}

fn caps() -> ModelCapabilities {
    ModelCapabilities {
        context_tokens: 200_000,
        max_output_tokens: 8_192,
        supports_tools: true,
        supports_images: true,
        supports_reasoning: true,
    }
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

fn tool_call_events(id: &str, name: &str, args: &str) -> Vec<ProviderEvent> {
    vec![
        ProviderEvent::ResponseStarted,
        ProviderEvent::ToolCallStarted {
            block: 0,
            id: id.into(),
            name: name.into(),
        },
        ProviderEvent::ToolCallArgumentsDelta {
            block: 0,
            json: args.into(),
        },
        ProviderEvent::ResponseCompleted {
            finish_reason: FinishReason::Stop,
        },
    ]
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let result = if std::env::var("KAYNINE_BASE_URL").is_ok() {
        rt.block_on(real_api_mode())
    } else {
        rt.block_on(run())
    };
    if let Err(e) = result {
        eprintln!("ACCEPTANCE FAILED: {e:?}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // 1. temp sqlite db
    let db = std::env::temp_dir().join(format!("kaynine-host-demo-{}.db", uuid::Uuid::new_v4()));
    println!("[1] db = {}", db.display());

    // 2. store + runtime
    let store = Arc::new(SqliteStore::open(&db)?);
    let runtime = AgentRuntime::new(store.clone());

    // 3. create session
    let sid = SessionId::from(format!("demo-{}", uuid::Uuid::new_v4()));
    let session = runtime
        .create_session(CreateSessionRequest {
            command: None,
            session_id: sid.clone(),
            definition_id: "demo".into(),
            definition_version: 1,
            default_model: ModelId::from("demo-model"),
            metadata: serde_json::json!({}),
        })
        .await?;
    println!("[3] session {} created", session.session_id);
    let branches = runtime.list_branches(&sid).await?;
    let main_branch = branches.first().ok_or("no default branch")?.clone();
    println!("[3] default branch = {}", main_branch.branch_id);

    // 4. subscribe
    let mut subscription = runtime.watch_session(&sid).await?;
    println!("[4] subscribed");

    // 5. start_run: tool-call turn then text turn
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(tool_call_events("c1", "echo", "{\"x\":1}"));
    provider.push_events(text_events("完成"));
    let echo: Arc<dyn Tool> = Arc::new(ScriptedTool::echo("echo"));
    let request = StartRunRequest {
        command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
        session_id: sid.clone(),
        branch_id: main_branch.branch_id.clone(),
        content: vec![ContentBlock::Text {
            text: "please echo".into(),
        }],
        model_override: None,
        reasoning_override: None,
        capabilities: caps(),
        system_prompt: "demo".into(),
        provider: provider.clone(),
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools: vec![echo],
        budget: BudgetPolicy::default(),
        max_turns: Some(4),
        policy: Arc::new(AllowAllPolicy),
        approval_timeout: None,
        prompt: None,
        compaction: None,
        compaction_selector: None,
    };
    let accepted = runtime.start_run(request).await?;
    println!("[5] run {} accepted", accepted.run_id);

    // 6. drain subscription until RunCompleted
    let mut saw_text_delta = false;
    let mut saw_turn_completed = false;
    let completed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match subscription.next().await {
                Some(SubscriptionItem::Snapshot(_)) => {}
                Some(SubscriptionItem::ResyncRequired) => {}
                Some(SubscriptionItem::Event(envelope)) => {
                    match &envelope.payload {
                        RealtimeEvent::TextDelta { .. } => saw_text_delta = true,
                        RealtimeEvent::TurnCompleted { .. } => saw_turn_completed = true,
                        RealtimeEvent::RunCompleted => return true,
                        RealtimeEvent::RunFailed { reason } => {
                            panic!("run failed: {reason:?}")
                        }
                        _ => {}
                    }
                }
                None => return false,
            }
        }
    })
    .await
    .map_err(|_| "timeout waiting for RunCompleted")?;
    if !completed {
        return Err("subscription closed before RunCompleted".into());
    }
    assert!(saw_text_delta, "expected TextDelta event");
    assert!(saw_turn_completed, "expected TurnCompleted event");
    println!("[6] RunCompleted observed (TextDelta={saw_text_delta}, TurnCompleted={saw_turn_completed})");

    // 7. shutdown
    let report = runtime.shutdown(Duration::from_secs(2)).await?;
    println!("[7] shutdown: {} session(s) released", report.released_sessions);

    // 8. NEW runtime on the SAME db — recovery
    let store2 = Arc::new(SqliteStore::open(&db)?);
    let runtime2 = AgentRuntime::new(store2.clone());
    let snapshot = runtime2.get_snapshot(&sid).await?;
    let chain = &snapshot.chains[&main_branch.branch_id];
    assert!(chain.len() >= 4, "expected >= 4 chain entries, got {}", chain.len());
    assert!(snapshot.current_revision > 0);
    println!(
        "[8] recovered: chain.len() = {}, current_revision = {}",
        chain.len(),
        snapshot.current_revision
    );

    // 9. fork at the tool-result entry (chains[main][2]). Forking at the
    // first assistant entry ([1]) would leave its tool call without a
    // result, which chain projection rejects as DanglingToolCall.
    let fork_entry = chain[2].entry_id.clone();
    let new_branch_id = BranchId::from(format!("{}_branch_{}", sid, uuid::Uuid::new_v4()));
    let owner = store2
        .acquire_lease(&sid, &format!("demo-owner-{}", uuid::Uuid::new_v4()), 30)
        .await?;
    let revision_now = runtime2.get_snapshot(&sid).await?.current_revision;
    let outcome = store2
        .fork_branch(ForkRequest {
            command: None,
            session_id: sid.clone(),
            from_branch_id: main_branch.branch_id.clone(),
            from_entry_id: fork_entry.clone(),
            new_branch_id: new_branch_id.clone(),
            expected_revision: revision_now,
            owner: owner.clone(),
        })
        .await?;
    // The manual fork lease must be released before the runtime actor can
    // acquire the session lease for the next run.
    store2.release_lease(&sid, &owner).await?;
    let branch = match outcome {
        ForkOutcome::Forked { branch, new_revision } => {
            println!("[9] forked branch {} at rev {new_revision}", branch.branch_id);
            branch
        }
        other => return Err(format!("fork failed: {other:?}").into()),
    };
    assert_eq!(branch.head_entry_id, Some(fork_entry));

    // 10. run on the forked branch
    let provider2 = Arc::new(FakeProvider::new(caps()));
    provider2.push_events(text_events("分支完成"));
    let request2 = StartRunRequest {
        command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
        session_id: sid.clone(),
        branch_id: new_branch_id.clone(),
        content: vec![ContentBlock::Text {
            text: "run on the fork".into(),
        }],
        model_override: None,
        reasoning_override: None,
        capabilities: caps(),
        system_prompt: "demo".into(),
        provider: provider2,
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools: vec![],
        budget: BudgetPolicy::default(),
        max_turns: Some(4),
        policy: Arc::new(AllowAllPolicy),
        approval_timeout: None,
        prompt: None,
        compaction: None,
        compaction_selector: None,
    };
    let accepted2 = runtime2.start_run(request2).await?;
    println!("[10] fork run {} started", accepted2.run_id);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let snapshot = runtime2.get_snapshot(&sid).await?;
        if snapshot.active_run.is_none() {
            let run = store2.get_run(&accepted2.run_id).await?.ok_or("run row missing")?;
            if run.state == RunState::Completed {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fork run did not complete; run = {:?}",
            store2.get_run(&accepted2.run_id).await?
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!("[10] fork run completed");

    runtime2.shutdown(Duration::from_secs(2)).await?;
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", db.display()));
    }

    println!("ACCEPTANCE OK");
    Ok(())
}
