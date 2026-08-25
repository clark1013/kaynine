//! Minimal Tauri v2 host for Kaynine (SPEC §14.6): create session, start run
//! against an OpenAI-compatible gateway with sandboxed file tools, watch the
//! session, and fork at an entry. Proof-of-integration only.

use kaynine::core::budget::BudgetPolicy;
use kaynine::core::error::{CredentialError, ProviderError};
use kaynine::core::event::RealtimeEvent;
use kaynine::core::ids::{BranchId, ModelId, SessionId};
use kaynine::core::message::ContentBlock;
use kaynine::core::policy::AllowAllPolicy;
use kaynine::core::provider::{
    CredentialProvider, CredentialRequest, Credentials, ModelCapabilities,
};
use kaynine::core::store::{CreateSessionRequest, ForkOutcome, ForkRequest, SessionStore};
use kaynine::core::tool::Tool;
use kaynine::providers::openai_compatible::OpenAiCompatibleProvider;
use kaynine::runtime::{AgentRuntime, StartRunRequest, SubscriptionItem};
use kaynine::store::sqlite::SqliteStore;
use kaynine::tools::files::FileTools;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tauri::{AppHandle, Emitter, Manager};

struct EnvCredentials;

#[async_trait::async_trait]
impl CredentialProvider for EnvCredentials {
    async fn resolve(&self, _request: CredentialRequest) -> Result<Credentials, CredentialError> {
        // KAYNINE_API_KEY / DEEPSEEK_API_KEY becomes the bearer token; without
        // a key the gateway in front of KAYNINE_BASE_URL is expected to
        // handle auth itself (e.g. a local proxy).
        let key = std::env::var("KAYNINE_API_KEY")
            .or_else(|_| std::env::var("DEEPSEEK_API_KEY"))
            .ok();
        Ok(Credentials {
            bearer: key,
            headers: Vec::new(),
        })
    }
}

struct App {
    runtime: Arc<AgentRuntime>,
    store: Arc<SqliteStore>,
    root: PathBuf,
    session: Mutex<Option<SessionId>>,
}

impl App {
    fn current_session(&self) -> Result<SessionId, String> {
        self.session
            .lock()
            .expect("session mutex poisoned")
            .clone()
            .ok_or_else(|| "no session; call create_session first".to_string())
    }

    async fn main_branch(&self, session: &SessionId) -> Result<BranchId, String> {
        let branches = self.runtime.list_branches(session).await.map_err(e)?;
        branches
            .first()
            .map(|b| b.branch_id.clone())
            .ok_or_else(|| "no default branch".to_string())
    }
}

fn e(err: kaynine::core::error::KaynineError) -> String {
    format!("{err:?}")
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

fn provider() -> Result<Arc<OpenAiCompatibleProvider>, String> {
    let base = std::env::var("KAYNINE_BASE_URL").unwrap_or_else(|_| "http://localhost:8080/v1".into());
    let model = std::env::var("KAYNINE_MODEL").unwrap_or_else(|_| "demo".into());
    let overrides = serde_json::json!({
        model: {
            "context_tokens": 200_000,
            "max_output_tokens": 8_192,
            "supports_tools": true,
            "supports_images": true,
            "supports_reasoning": true,
        }
    });
    OpenAiCompatibleProvider::new("", &base, overrides).map(Arc::new).map_err(|err: ProviderError| err.to_string())
}

#[tauri::command]
async fn create_session(app: tauri::State<'_, App>) -> Result<String, String> {
    let sid = SessionId::from(format!("tauri-{}", uuid::Uuid::new_v4()));
    app.runtime
        .create_session(CreateSessionRequest {
            command: None,
            session_id: sid.clone(),
            definition_id: "tauri-demo".into(),
            definition_version: 1,
            default_model: ModelId::from("demo"),
            metadata: serde_json::json!({}),
        })
        .await
        .map_err(e)?;
    *app.session.lock().expect("session mutex poisoned") = Some(sid.clone());
    Ok(sid.to_string())
}

#[tauri::command]
async fn start_run(handle: AppHandle, app: tauri::State<'_, App>, input: String) -> Result<String, String> {
    let session = app.current_session()?;
    let branch = app.main_branch(&session).await?;
    // Subscribe BEFORE start_run: a fast-failing run (auth error, bad model
    // id) emits all its events within milliseconds, and a subscription taken
    // afterwards would miss every one of them.
    let mut subscription = app.runtime.watch_session(&session).await.map_err(e)?;
    let provider = provider()?;
    let pack = FileTools::new(app.root.clone());
    let tools: Vec<Arc<dyn Tool>> = vec![pack.read_file_tool(), pack.write_file_tool()];
    let model = std::env::var("KAYNINE_MODEL").unwrap_or_else(|_| "demo".into());
    let request = StartRunRequest {
        command_id: format!("cmd-{}", uuid::Uuid::new_v4()),
        session_id: session.clone(),
        branch_id: branch,
        content: vec![ContentBlock::Text { text: input }],
        model_override: Some(ModelId::from(model)),
        reasoning_override: None,
        capabilities: caps(),
        system_prompt: "kaynine tauri demo".into(),
        provider: provider.clone(),
        token_counter: provider,
        credentials: Arc::new(EnvCredentials),
        tools,
        budget: BudgetPolicy::default(),
        max_turns: Some(16),
        policy: Arc::new(AllowAllPolicy),
        approval_timeout: None,
        prompt: None,
        compaction: None,
        compaction_selector: None,
    };
    let accepted = match app.runtime.start_run(request).await {
        Ok(accepted) => accepted,
        Err(err) => {
            println!("[kaynine] start_run failed: {err:?}");
            return Err(e(err));
        }
    };
    let run_id = accepted.run_id.to_string();
    println!("[kaynine] run {run_id} accepted, forwarding events");

    // Forward session events to the webview until the run reaches a terminal
    // state (v0.1 minimal: broadcast emitter, no per-window channel).
    tauri::async_runtime::spawn(async move {
        loop {
            match subscription.next().await {
                Some(SubscriptionItem::Event(envelope)) => {
                    println!("[kaynine] event: {:?}", envelope.payload);
                    let terminal = matches!(
                        envelope.payload,
                        RealtimeEvent::RunCompleted
                            | RealtimeEvent::RunFailed { .. }
                            | RealtimeEvent::RunCancelled
                    );
                    if let Err(err) = handle.emit(
                        "run-event",
                        serde_json::json!({
                            "session_id": envelope.session_id,
                            "run_id": envelope.run_id,
                            "event": envelope.payload,
                        }),
                    ) {
                        println!("[kaynine] emit failed: {err}");
                    }
                    if terminal {
                        return;
                    }
                }
                Some(_) => {}
                None => return,
            }
        }
    });
    Ok(run_id)
}

#[tauri::command]
async fn watch_current(app: tauri::State<'_, App>) -> Result<serde_json::Value, String> {
    let session = app.current_session()?;
    let snapshot = app.runtime.get_snapshot(&session).await.map_err(e)?;
    serde_json::to_value(&snapshot).map_err(|err| err.to_string())
}

#[tauri::command]
async fn fork_at(
    app: tauri::State<'_, App>,
    entry_id: String,
) -> Result<serde_json::Value, String> {
    let session = app.current_session()?;
    let from_branch = app.main_branch(&session).await?;
    let owner_id = format!("tauri-fork-{}", uuid::Uuid::new_v4());
    let owner = app.store.acquire_lease(&session, &owner_id, 30).await.map_err(e)?;
    let revision = app.runtime.get_snapshot(&session).await.map_err(e)?.current_revision;
    let new_branch = BranchId::from(format!("{}_branch_{}", session, uuid::Uuid::new_v4()));
    let outcome = app
        .store
        .fork_branch(ForkRequest {
            command: None,
            session_id: session.clone(),
            from_branch_id: from_branch,
            from_entry_id: entry_id.into(),
            new_branch_id: new_branch.clone(),
            expected_revision: revision,
            owner: owner.clone(),
        })
        .await
        .map_err(e)?;
    app.store.release_lease(&session, &owner).await.map_err(e)?;
    match outcome {
        ForkOutcome::Forked { branch, new_revision } => Ok(serde_json::json!({
            "branch_id": branch.branch_id,
            "head_entry_id": branch.head_entry_id,
            "new_revision": new_revision,
        })),
        other => Err(format!("{other:?}")),
    }
}

fn main() {
    tauri::Builder::default()
        .setup(|app| {
            let dir = app.path().app_data_dir().expect("app data dir");
            std::fs::create_dir_all(&dir).expect("create app data dir");
            let store = Arc::new(SqliteStore::open(&dir.join("demo.db")).expect("open store"));
            let runtime = Arc::new(AgentRuntime::new(store.clone()));
            app.manage(App {
                runtime,
                store,
                root: dir,
                session: Mutex::new(None),
            });
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            create_session,
            start_run,
            watch_current,
            fork_at
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
