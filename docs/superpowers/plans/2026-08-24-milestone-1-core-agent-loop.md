# 里程碑一:Core 领域类型与 Agent Loop 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建立 Kaynine Rust workspace 与 `kaynine-core` crate:领域 ID、消息、事件、错误、Provider/Tool 端口、确定性 ResponseAssembler、消息链校验、预算决策、Provider 无关 Agent Loop,以及可复用的 Fake Provider/TokenCounter/Tool,全部通过 TDD 交付。

**Architecture:** 5-crate workspace(spec §3),本里程碑只在 `kaynine-core` 实现真实内容,其余 4 个 crate 为空占位(后续里程碑填充)。Agent Loop 是纯内存异步引擎:输入消息链,驱动 Turn 循环(计数→预算→流式→组装→工具批次),通过 mpsc 通道发出实时事件;持久化由后续里程碑的 Runtime/Store 负责,本里程碑不涉及 SQLite。

**Tech Stack:** Rust 2021、tokio 1(rt/sync/time/macros)、tokio-util(CancellationToken)、async-trait(dyn 兼容异步 trait)、serde/serde_json、thiserror 2、uuid v4、futures 0.3(stream)、tracing。

**规格对照:** 设计规格 `docs/superpowers/specs/2026-08-24-kaynine-agent-framework-design.md`(下称 SPEC)。本计划覆盖 SPEC §16 阶段 1-2。已锁定的全局决策:SQLite 用 rusqlite(里程碑三引入);HTTP 用 reqwest(里程碑五引入)。

---

## 文件结构

```text
kaynine/
├─ Cargo.toml                        workspace 根
└─ crates/
   ├─ kaynine-core/
   │  ├─ Cargo.toml
   │  └─ src/
   │     ├─ lib.rs                   模块声明与 re-export
   │     ├─ ids.rs                   SessionId 等 8 个 ID newtype + Provider 常量
   │     ├─ message.rs               ContentBlock/Message/ToolResultPayload/FinishReason/Usage/BinaryRef
   │     ├─ error.rs                 ProviderError/ToolError/CredentialError/PromptError/ContextError/StoreError/KaynineError/RunFailureReason
   │     ├─ event.rs                 EventEnvelope<E> + RealtimeEvent
   │     ├─ provider.rs              ModelProvider/TokenCounter/CredentialProvider trait + ModelRequest/ModelMessage/ProviderEvent/ModelCapabilities/TokenMeasurement/Credentials + 能力校验
   │     ├─ tool.rs                  Tool trait + ToolSpec/Concurrency/Capability/PreparedToolCall/ToolOutput/上下文
   │     ├─ assembler.rs             ResponseAssembler 状态机
   │     ├─ chain.rs                 消息链投影与悬空 Tool Call 校验
   │     ├─ budget.rs                BudgetPolicy + evaluate
   │     ├─ agent_loop.rs            run_agent_loop + LoopParams + LoopOutcome
   │     ├─ testing.rs               FakeProvider/FakeTokenCounter/FakeCredentialProvider/ScriptedTool
   │     └─ tests/agent_loop.rs      Agent Loop 集成测试
   ├─ kaynine-runtime/               空占位(lib.rs 空文件)
   ├─ kaynine-providers/             空占位
   ├─ kaynine-store/                 空占位
   └─ kaynine-tools/                 空占位
```

---

### Task 1: Workspace 脚手架

**Files:**
- Create: `Cargo.toml`
- Create: `crates/kaynine-core/Cargo.toml`
- Create: `crates/kaynine-core/src/lib.rs`
- Create: `crates/kaynine-runtime/Cargo.toml`
- Create: `crates/kaynine-runtime/src/lib.rs`
- Create: `crates/kaynine-providers/Cargo.toml`
- Create: `crates/kaynine-providers/src/lib.rs`
- Create: `crates/kaynine-store/Cargo.toml`
- Create: `crates/kaynine-store/src/lib.rs`
- Create: `crates/kaynine-tools/Cargo.toml`
- Create: `crates/kaynine-tools/src/lib.rs`

- [ ] **Step 1: 验证工具链**

Run: `cargo --version`
Expected: 输出 `cargo 1.xx.x` 版本号(任何 ≥1.75 版本)。

- [ ] **Step 2: 写 workspace 根 `Cargo.toml`**

```toml
[workspace]
resolver = "2"
members = [
    "crates/kaynine-core",
    "crates/kaynine-runtime",
    "crates/kaynine-providers",
    "crates/kaynine-store",
    "crates/kaynine-tools",
]

[workspace.package]
version = "0.1.0"
edition = "2021"
license = "UNLICENSED"

[workspace.dependencies]
tokio = { version = "1", features = ["rt", "rt-multi-thread", "macros", "sync", "time"] }
tokio-util = { version = "0.7", features = ["rt"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
thiserror = "2"
async-trait = "0.1"
uuid = { version = "1", features = ["v4"] }
futures = "0.3"
tracing = "0.1"
```

- [ ] **Step 3: 写 `crates/kaynine-core/Cargo.toml`**

```toml
[package]
name = "kaynine-core"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
tokio = { workspace = true }
tokio-util = { workspace = true }
serde = { workspace = true }
serde_json = { workspace = true }
thiserror = { workspace = true }
async-trait = { workspace = true }
uuid = { workspace = true }
futures = { workspace = true }
tracing = { workspace = true }
```

- [ ] **Step 4: 写其余 4 个占位 crate 的 `Cargo.toml`(以 runtime 为例,其余替换 name)**

```toml
[package]
name = "kaynine-runtime"
version.workspace = true
edition.workspace = true
license.workspace = true

[dependencies]
```

`kaynine-providers`、`kaynine-store`、`kaynine-tools` 同样写法,仅 `name` 不同。

- [ ] **Step 5: 创建全部 5 个 `src/lib.rs`**

kaynine-core 的 lib.rs:

```rust
pub mod agent_loop;
pub mod assembler;
pub mod budget;
pub mod chain;
pub mod error;
pub mod event;
pub mod ids;
pub mod message;
pub mod provider;
pub mod testing;
pub mod tool;
```

其余 4 个 crate 的 lib.rs 创建为只含一个空行的文件。

- [ ] **Step 6: 创建占位模块让 core 编译通过**

由于 Task 1 时上述模块尚不存在,先在每个模块位置创建空文件:`crates/kaynine-core/src/ids.rs` 等 11 个文件,内容均为 `pub struct Placeholder;`(Task 2-12 会逐一整体替换)。`testing.rs` 同样占位。

- [ ] **Step 7: 验证构建与测试**

Run: `cargo build --workspace && cargo test --workspace`
Expected: 两个命令均成功(0 tests 也算通过)。

- [ ] **Step 8: Commit**

```bash
git add Cargo.toml Cargo.lock crates/
git commit -m "chore: scaffold five-crate workspace"
```

---

### Task 2: 领域 ID

**Files:**
- Modify: `crates/kaynine-core/src/ids.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试(追加到文件末尾)**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_ids_are_unique() {
        assert_ne!(SessionId::generate(), SessionId::generate());
    }

    #[test]
    fn ids_roundtrip_through_serde() {
        let id = RunId::from("run-123");
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, "\"run-123\"");
        let back: RunId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
    }

    #[test]
    fn ids_convert_from_str_and_string() {
        let a: BranchId = "b1".into();
        let b: BranchId = String::from("b2").into();
        assert_eq!(a.as_ref(), "b1");
        assert_eq!(b.to_string(), "b2");
    }

    #[test]
    fn provider_constants_match_spec() {
        assert_eq!(ProviderId::OPENAI, "openai");
        assert_eq!(ProviderId::OPENAI_COMPATIBLE, "openai-compatible");
        assert_eq!(ProviderId::ANTHROPIC, "anthropic");
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core ids`
Expected: 编译失败(`generate`/`OPENAI` 等不存在)。

- [ ] **Step 3: 实现 `ids.rs`(整体替换)**

```rust
use serde::{Deserialize, Serialize};
use uuid::Uuid;

macro_rules! define_id {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub struct $name(pub String);

        impl $name {
            pub fn generate() -> Self {
                Self(Uuid::new_v4().to_string())
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_string())
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

define_id!(SessionId);
define_id!(BranchId);
define_id!(RunId);
define_id!(TurnId);
define_id!(EntryId);
define_id!(ToolCallId);
define_id!(ProviderId);
define_id!(ModelId);

impl ProviderId {
    pub const OPENAI: &'static str = "openai";
    pub const OPENAI_COMPATIBLE: &'static str = "openai-compatible";
    pub const ANTHROPIC: &'static str = "anthropic";
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core ids`
Expected: 4 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/ids.rs
git commit -m "feat(core): domain id newtypes"
```

---

### Task 3: Message 与内容块

**Files:**
- Modify: `crates/kaynine-core/src/message.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_roundtrips_through_serde() {
        let msg = Message::Assistant {
            blocks: vec![
                ContentBlock::Reasoning { text: "thinking".into(), provider_state: None },
                ContentBlock::ToolCall {
                    id: ToolCallId::from("call-1"),
                    name: "read_file".into(),
                    arguments: serde_json::json!({"path": "/tmp/a"}),
                },
            ],
            finish_reason: FinishReason::Stop,
            truncated: false,
        };
        let json = serde_json::to_string(&msg).unwrap();
        let back: Message = serde_json::from_str(&json).unwrap();
        assert_eq!(back, msg);
    }

    #[test]
    fn tool_call_extraction_preserves_order() {
        let msg = Message::Assistant {
            blocks: vec![
                ContentBlock::Text { text: "hi".into() },
                ContentBlock::ToolCall {
                    id: ToolCallId::from("c1"),
                    name: "a".into(),
                    arguments: serde_json::json!({}),
                },
                ContentBlock::ToolCall {
                    id: ToolCallId::from("c2"),
                    name: "b".into(),
                    arguments: serde_json::json!({}),
                },
            ],
            finish_reason: FinishReason::Stop,
            truncated: false,
        };
        let calls = msg.tool_calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, ToolCallId::from("c1"));
        assert_eq!(calls[1].1, "b");
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core message`
Expected: 编译失败。

- [ ] **Step 3: 实现 `message.rs`(整体替换,SPEC §4.4)**

```rust
use crate::ids::ToolCallId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ContentBlock {
    Text {
        text: String,
    },
    Image {
        media_type: String,
        data: BinaryRef,
    },
    Reasoning {
        text: String,
        provider_state: Option<Value>,
    },
    ToolCall {
        id: ToolCallId,
        name: String,
        arguments: Value,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BinaryRef {
    pub sha256: String,
    pub byte_len: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Message {
    User {
        blocks: Vec<ContentBlock>,
    },
    Assistant {
        blocks: Vec<ContentBlock>,
        finish_reason: FinishReason,
        truncated: bool,
    },
    ToolResult {
        results: Vec<ToolResultPayload>,
    },
    Summary {
        text: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResultPayload {
    pub call_id: ToolCallId,
    pub is_error: bool,
    pub text: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FinishReason {
    Stop,
    Length,
    ContentFilter,
    Other,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_input_tokens: Option<u64>,
}

impl Message {
    pub fn tool_calls(&self) -> Vec<(ToolCallId, String, Value)> {
        match self {
            Message::Assistant { blocks, .. } => blocks
                .iter()
                .filter_map(|b| match b {
                    ContentBlock::ToolCall { id, name, arguments } => {
                        Some((id.clone(), name.clone(), arguments.clone()))
                    }
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        }
    }
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core message`
Expected: 2 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/message.rs
git commit -m "feat(core): message and content blocks"
```

---

### Task 4: 错误分类

**Files:**
- Modify: `crates/kaynine-core/src/error.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kaynine_error_roundtrips() {
        let err = KaynineError::SessionBusy;
        let json = serde_json::to_string(&err).unwrap();
        let back: KaynineError = serde_json::from_str(&json).unwrap();
        assert_eq!(back, err);
    }

    #[test]
    fn run_failure_reason_roundtrips_with_payload() {
        let reason = RunFailureReason::ContextBudgetExceeded {
            measured_tokens: 100,
            available_tokens: 50,
            source: TokenMeasurementSource::Heuristic,
        };
        let json = serde_json::to_string(&reason).unwrap();
        let back: RunFailureReason = serde_json::from_str(&json).unwrap();
        assert_eq!(back, reason);
    }

    #[test]
    fn provider_error_covers_spec_categories() {
        let categories = [
            ProviderError::Auth,
            ProviderError::RateLimit,
            ProviderError::ContextOverflow,
            ProviderError::InvalidRequest("x".into()),
            ProviderError::Network("x".into()),
            ProviderError::Protocol("x".into()),
            ProviderError::Cancelled,
            ProviderError::Unknown("x".into()),
        ];
        for c in categories {
            let json = serde_json::to_string(&c).unwrap();
            let back: ProviderError = serde_json::from_str(&json).unwrap();
            assert_eq!(back, c);
        }
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core error`
Expected: 编译失败。

- [ ] **Step 3: 实现 `error.rs`(整体替换,SPEC §13 + §6.6)**

```rust
use crate::ids::{ModelId, ProviderId};
use crate::provider::TokenMeasurementSource;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum ProviderError {
    #[error("authentication failed")]
    Auth,
    #[error("rate limited")]
    RateLimit,
    #[error("context overflow")]
    ContextOverflow,
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("network error: {0}")]
    Network(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("cancelled")]
    Cancelled,
    #[error("unknown provider error: {0}")]
    Unknown(String),
}

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum ToolError {
    #[error("invalid arguments: {0}")]
    InvalidArguments(String),
    #[error("execution failed: {0}")]
    Execution(String),
    #[error("cancelled")]
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum CredentialError {
    #[error("credential resolve failed: {0}")]
    Resolve(String),
}

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum PromptError {
    #[error("prompt render failed: {0}")]
    Render(String),
}

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum ContextError {
    #[error("context load failed: {0}")]
    Load(String),
}

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum StoreError {
    #[error("store io error: {0}")]
    Io(String),
    #[error("store internal error: {0}")]
    Internal(String),
}

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum KaynineError {
    #[error("invalid request")]
    InvalidRequest,
    #[error("session not found")]
    SessionNotFound,
    #[error("session busy")]
    SessionBusy,
    #[error("run already active")]
    RunAlreadyActive,
    #[error("revision conflict")]
    RevisionConflict,
    #[error("idempotency conflict")]
    IdempotencyConflict,
    #[error("approval expired")]
    ApprovalExpired,
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("internal error")]
    Internal,
}

#[derive(Clone, Debug, PartialEq, Error, Serialize, Deserialize)]
pub enum RunFailureReason {
    #[error("agent definition unavailable")]
    DefinitionUnavailable,
    #[error("model capability mismatch: {requirement} (provider {provider}, model {model})")]
    ModelCapabilityMismatch {
        requirement: String,
        provider: ProviderId,
        model: ModelId,
    },
    #[error("context budget exceeded: {measured_tokens} > {available_tokens}")]
    ContextBudgetExceeded {
        measured_tokens: u64,
        available_tokens: u64,
        source: TokenMeasurementSource,
    },
    #[error("provider failure: {0}")]
    Provider(#[from] ProviderError),
    #[error("prompt failure: {0}")]
    Prompt(#[from] PromptError),
    #[error("context provider failure: {0}")]
    Context(#[from] ContextError),
    #[error("store failure: {0}")]
    Store(#[from] StoreError),
    #[error("internal error")]
    Internal,
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core error`
Expected: 3 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/error.rs
git commit -m "feat(core): error taxonomy per spec"
```

---

### Task 5: 事件信封与实时事件

**Files:**
- Modify: `crates/kaynine-core/src/event.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_roundtrips() {
        let env = EventEnvelope {
            session_id: SessionId::from("s1"),
            branch_id: BranchId::from("b1"),
            run_id: Some(RunId::from("r1")),
            revision: 7,
            run_seq: Some(3),
            payload: RealtimeEvent::TextDelta { block: 0, text: "你".into() },
        };
        let json = serde_json::to_string(&env).unwrap();
        let back: EventEnvelope<RealtimeEvent> = serde_json::from_str(&json).unwrap();
        assert_eq!(back, env);
    }

    #[test]
    fn run_seq_is_optional_for_non_run_events() {
        let env = EventEnvelope {
            session_id: SessionId::from("s1"),
            branch_id: BranchId::from("b1"),
            run_id: None,
            revision: 1,
            run_seq: None,
            payload: RealtimeEvent::RunCompleted,
        };
        let json = serde_json::to_string(&env).unwrap();
        assert!(json.contains("\"run_seq\":null"));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core event`
Expected: 编译失败。

- [ ] **Step 3: 实现 `event.rs`(整体替换,SPEC §5.3)**

```rust
use crate::error::RunFailureReason;
use crate::ids::{BranchId, RunId, SessionId, ToolCallId};
use crate::message::{FinishReason, Usage};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope<E> {
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub run_id: Option<RunId>,
    pub revision: u64,
    pub run_seq: Option<u64>,
    pub payload: E,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum RealtimeEvent {
    RunStarted,
    TurnStarted { turn: u32 },
    TextDelta { block: u32, text: String },
    ReasoningDelta { block: u32, text: String },
    ToolCallStarted { block: u32, id: ToolCallId, name: String },
    UsageUpdated { usage: Usage },
    ToolProgress { call_id: ToolCallId, message: String },
    TurnCompleted { finish_reason: FinishReason },
    RunCompleted,
    RunFailed { reason: RunFailureReason },
    RunCancelled,
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core event`
Expected: 2 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/event.rs
git commit -m "feat(core): event envelope and realtime events"
```

---

### Task 6: Provider 端口与统一类型

**Files:**
- Modify: `crates/kaynine-core/src/provider.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    fn caps(supports_tools: bool, supports_images: bool, supports_reasoning: bool) -> ModelCapabilities {
        ModelCapabilities {
            context_tokens: 200_000,
            max_output_tokens: 8_192,
            supports_tools,
            supports_images,
            supports_reasoning,
        }
    }

    fn request_with_tools(n: usize, reasoning: ReasoningLevel, image: bool) -> ModelRequest {
        let mut blocks = vec![ContentBlock::Text { text: "q".into() }];
        if image {
            blocks.push(ContentBlock::Image {
                media_type: "image/png".into(),
                data: BinaryRef { sha256: "h".into(), byte_len: 1 },
            });
        }
        ModelRequest {
            model: ModelId::from("m"),
            system_prompt: String::new(),
            messages: vec![ModelMessage::User { blocks }],
            tools: (0..n)
                .map(|i| ToolSpec {
                    name: format!("t{i}"),
                    description: String::new(),
                    parameters_schema: serde_json::json!({"type": "object"}),
                    concurrency: Concurrency::Sequential,
                })
                .collect(),
            reasoning,
            generation: GenerationOptions::default(),
            provider_options: serde_json::Value::Null,
        }
    }

    #[test]
    fn rejects_tools_when_unsupported() {
        let err = validate_request_capabilities(
            &ProviderId::from(ProviderId::ANTHROPIC),
            &request_with_tools(1, ReasoningLevel::Off, false),
            &caps(false, true, true),
        )
        .unwrap_err();
        assert!(matches!(err, RunFailureReason::ModelCapabilityMismatch { requirement, .. } if requirement == "tools"));
    }

    #[test]
    fn rejects_images_when_unsupported() {
        let err = validate_request_capabilities(
            &ProviderId::from(ProviderId::ANTHROPIC),
            &request_with_tools(0, ReasoningLevel::Off, true),
            &caps(true, false, true),
        )
        .unwrap_err();
        assert!(matches!(err, RunFailureReason::ModelCapabilityMismatch { requirement, .. } if requirement == "images"));
    }

    #[test]
    fn rejects_reasoning_when_unsupported() {
        let err = validate_request_capabilities(
            &ProviderId::from(ProviderId::ANTHROPIC),
            &request_with_tools(0, ReasoningLevel::High, false),
            &caps(true, true, false),
        )
        .unwrap_err();
        assert!(matches!(err, RunFailureReason::ModelCapabilityMismatch { requirement, .. } if requirement == "reasoning"));
    }

    #[test]
    fn accepts_matching_request() {
        assert!(validate_request_capabilities(
            &ProviderId::from(ProviderId::ANTHROPIC),
            &request_with_tools(2, ReasoningLevel::Medium, true),
            &caps(true, true, true),
        )
        .is_ok());
    }

    #[test]
    fn request_roundtrips_through_serde() {
        let req = request_with_tools(1, ReasoningLevel::Off, false);
        let json = serde_json::to_string(&req).unwrap();
        let back: ModelRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(back, req);
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core provider`
Expected: 编译失败。

- [ ] **Step 3: 实现 `provider.rs`(整体替换,SPEC §6.1-§6.4 + §10)**

```rust
use crate::error::{CredentialError, ProviderError, RunFailureReason};
use crate::ids::{ModelId, ProviderId};
use crate::message::{ContentBlock, FinishReason, ToolResultPayload, Usage};
use crate::tool::{Concurrency, ToolSpec};
use async_trait::async_trait;
use futures_core::Stream;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::pin::Pin;
use tokio_util::sync::CancellationToken;

pub type ProviderStream = Pin<Box<dyn Stream<Item = Result<ProviderEvent, ProviderError>> + Send>>;

#[async_trait]
pub trait ModelProvider: Send + Sync {
    fn id(&self) -> ProviderId;

    async fn capabilities(
        &self,
        model: &ModelId,
        credentials: &dyn CredentialProvider,
        cancel: CancellationToken,
    ) -> Result<ModelCapabilities, ProviderError>;

    async fn stream(
        &self,
        request: ModelRequest,
        credentials: &dyn CredentialProvider,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError>;
}

#[async_trait]
pub trait TokenCounter: Send + Sync {
    async fn count_input(
        &self,
        request: &ModelRequest,
        credentials: &dyn CredentialProvider,
        cancel: CancellationToken,
    ) -> Result<TokenMeasurement, ProviderError>;
}

#[async_trait]
pub trait CredentialProvider: Send + Sync {
    async fn resolve(&self, request: CredentialRequest) -> Result<Credentials, CredentialError>;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CredentialRequest {
    pub provider_id: ProviderId,
    pub model: ModelId,
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Credentials {
    pub bearer: Option<String>,
    pub headers: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelRequest {
    pub model: ModelId,
    pub system_prompt: String,
    pub messages: Vec<ModelMessage>,
    pub tools: Vec<ToolSpec>,
    pub reasoning: ReasoningLevel,
    pub generation: GenerationOptions,
    pub provider_options: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role")]
pub enum ModelMessage {
    User {
        blocks: Vec<ContentBlock>,
    },
    Assistant {
        blocks: Vec<ContentBlock>,
    },
    ToolResults {
        results: Vec<ToolResultPayload>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReasoningLevel {
    Off,
    Low,
    Medium,
    High,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GenerationOptions {
    pub max_output_tokens: Option<u64>,
    pub temperature: Option<f64>,
}

impl Default for GenerationOptions {
    fn default() -> Self {
        Self {
            max_output_tokens: None,
            temperature: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelCapabilities {
    pub context_tokens: u32,
    pub max_output_tokens: u32,
    pub supports_tools: bool,
    pub supports_images: bool,
    pub supports_reasoning: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TokenMeasurementSource {
    ExactProvider,
    ExactLocal,
    UsageCalibrated,
    Heuristic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenMeasurement {
    pub input_tokens: u64,
    pub source: TokenMeasurementSource,
    pub safety_margin_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ProviderEvent {
    ResponseStarted,
    TextDelta { block: u32, text: String },
    ReasoningDelta { block: u32, text: String },
    ToolCallStarted { block: u32, id: String, name: String },
    ToolCallArgumentsDelta { block: u32, json: String },
    UsageUpdated(Usage),
    ResponseCompleted { finish_reason: FinishReason },
}

pub fn validate_request_capabilities(
    provider_id: &ProviderId,
    request: &ModelRequest,
    capabilities: &ModelCapabilities,
) -> Result<(), RunFailureReason> {
    let mismatch = |requirement: &str| RunFailureReason::ModelCapabilityMismatch {
        requirement: requirement.to_string(),
        provider: provider_id.clone(),
        model: request.model.clone(),
    };
    if !request.tools.is_empty() && !capabilities.supports_tools {
        return Err(mismatch("tools"));
    }
    let has_image = request.messages.iter().any(|m| match m {
        ModelMessage::User { blocks } | ModelMessage::Assistant { blocks } => {
            blocks.iter().any(|b| matches!(b, ContentBlock::Image { .. }))
        }
        ModelMessage::ToolResults { .. } => false,
    });
    if has_image && !capabilities.supports_images {
        return Err(mismatch("images"));
    }
    if request.reasoning != ReasoningLevel::Off && !capabilities.supports_reasoning {
        return Err(mismatch("reasoning"));
    }
    Ok(())
}
```

注意:`ToolSpec`/`Concurrency` 定义在 `tool.rs`(Task 7),本任务先在 `tool.rs` 占位文件中临时写上最小定义(Task 7 整体替换):

```rust
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters_schema: Value,
    pub concurrency: Concurrency,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Concurrency {
    Sequential,
    ParallelSafe,
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core provider`
Expected: 5 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/provider.rs crates/kaynine-core/src/tool.rs
git commit -m "feat(core): provider ports, request types, capability validation"
```

---

### Task 7: Tool 端口

**Files:**
- Modify: `crates/kaynine-core/src/tool.rs`(整体替换)

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn prepare_then_execute_roundtrip() {
        let tool = PassthroughTool;
        let ctx = ToolContext {
            session_id: SessionId::from("s"),
            run_id: RunId::from("r"),
            turn_id: TurnId::from("t"),
            call_id: ToolCallId::from("c1"),
        };
        let prepared = tool
            .prepare(serde_json::json!({"x": 1}), &ctx)
            .await
            .unwrap();
        assert_eq!(prepared.call_id, ToolCallId::from("c1"));
        assert_eq!(prepared.arguments, serde_json::json!({"x": 1}));
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let out = tool
            .execute(
                prepared,
                ToolExecutionContext {
                    cancel: CancellationToken::new(),
                    progress: tx,
                },
            )
            .await
            .unwrap();
        assert_eq!(out.text, "{\"x\":1}");
    }

    struct PassthroughTool;

    #[async_trait::async_trait]
    impl Tool for PassthroughTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "passthrough".into(),
                description: String::new(),
                parameters_schema: serde_json::json!({"type": "object"}),
                concurrency: Concurrency::Sequential,
            }
        }

        async fn prepare(
            &self,
            arguments: Value,
            context: &ToolContext,
        ) -> Result<PreparedToolCall, ToolError> {
            Ok(PreparedToolCall {
                call_id: context.call_id.clone(),
                name: self.spec().name,
                arguments,
                capabilities: Vec::new(),
            })
        }

        async fn execute(
            &self,
            call: PreparedToolCall,
            _context: ToolExecutionContext,
        ) -> Result<ToolOutput, ToolError> {
            Ok(ToolOutput {
                is_error: false,
                text: call.arguments.to_string(),
            })
        }
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core tool`
Expected: 编译失败(`Tool` 等 trait 不存在)。

- [ ] **Step 3: 实现 `tool.rs`(整体替换,SPEC §8.1-§8.2 + §8.4)**

```rust
use crate::error::ToolError;
use crate::ids::{RunId, SessionId, ToolCallId, TurnId};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub parameters_schema: Value,
    pub concurrency: Concurrency,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Concurrency {
    Sequential,
    ParallelSafe,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "capability")]
pub enum Capability {
    FileRead { path: PathBuf },
    FileWrite { path: PathBuf },
    ProcessSpawn { program: String, cwd: PathBuf },
    NetworkAccess { origin: String },
    SecretUse { credential: String },
    ExternalMutation {
        namespace: String,
        action: String,
        resource: String,
    },
    Product {
        namespace: String,
        action: String,
        resource: Value,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PreparedToolCall {
    pub call_id: ToolCallId,
    pub name: String,
    pub arguments: Value,
    pub capabilities: Vec<Capability>,
}

pub struct ToolContext {
    pub session_id: SessionId,
    pub run_id: RunId,
    pub turn_id: TurnId,
    pub call_id: ToolCallId,
}

pub struct ToolExecutionContext {
    pub cancel: CancellationToken,
    pub progress: mpsc::Sender<ToolProgress>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolProgress {
    pub call_id: ToolCallId,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolOutput {
    pub is_error: bool,
    pub text: String,
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;

    async fn prepare(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<PreparedToolCall, ToolError>;

    async fn execute(
        &self,
        call: PreparedToolCall,
        context: ToolExecutionContext,
    ) -> Result<ToolOutput, ToolError>;
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core tool`
Expected: 1 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/tool.rs
git commit -m "feat(core): tool port with capabilities and contexts"
```

---

### Task 8: ResponseAssembler

**Files:**
- Modify: `crates/kaynine-core/src/assembler.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试(SPEC §14.1 乱序/不完整块/truncated/无效参数)**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    fn assembler_with(events: Vec<ProviderEvent>) -> ResponseAssembler {
        let mut a = ResponseAssembler::new();
        for e in events {
            a.push(e).unwrap();
        }
        a
    }

    #[test]
    fn assembles_text_reasoning_and_tool_call_in_order() {
        let a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::TextDelta { block: 0, text: "你好".into() },
            ProviderEvent::ReasoningDelta { block: 1, text: "think".into() },
            ProviderEvent::ToolCallStarted { block: 2, id: "c1".into(), name: "read".into() },
            ProviderEvent::ToolCallArgumentsDelta { block: 2, json: "{\"path\":".into() },
            ProviderEvent::ToolCallArgumentsDelta { block: 2, json: "\"/a\"}".into() },
            ProviderEvent::UsageUpdated(Usage { input_tokens: 10, output_tokens: 5, cached_input_tokens: None }),
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
        ]);
        match a.finalize() {
            Assembled::Complete { blocks, usage, finish_reason } => {
                assert_eq!(finish_reason, FinishReason::Stop);
                assert_eq!(usage.unwrap().input_tokens, 10);
                assert_eq!(blocks.len(), 3);
                assert_eq!(blocks[0], ContentBlock::Text { text: "你好".into() });
                match &blocks[2] {
                    ContentBlock::ToolCall { id, name, arguments } => {
                        assert_eq!(id, &ToolCallId::from("c1"));
                        assert_eq!(name, "read");
                        assert_eq!(arguments, &serde_json::json!({"path": "/a"}));
                    }
                    other => panic!("unexpected block: {other:?}"),
                }
            }
            other => panic!("expected complete, got {other:?}"),
        }
    }

    #[test]
    fn delta_before_start_is_rejected() {
        let mut a = ResponseAssembler::new();
        let err = a
            .push(ProviderEvent::TextDelta { block: 0, text: "x".into() })
            .unwrap_err();
        assert!(matches!(err, AssemblyError::EventBeforeStart));
    }

    #[test]
    fn double_start_is_rejected() {
        let mut a = ResponseAssembler::new();
        a.push(ProviderEvent::ResponseStarted).unwrap();
        assert!(matches!(
            a.push(ProviderEvent::ResponseStarted).unwrap_err(),
            AssemblyError::DoubleStart
        ));
    }

    #[test]
    fn event_after_completed_is_rejected() {
        let mut a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
        ]);
        assert!(matches!(
            a.push(ProviderEvent::TextDelta { block: 0, text: "x".into() }).unwrap_err(),
            AssemblyError::EventAfterCompleted
        ));
    }

    #[test]
    fn delta_for_lower_block_index_is_rejected() {
        let mut a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::TextDelta { block: 1, text: "a".into() },
        ]);
        assert!(matches!(
            a.push(ProviderEvent::TextDelta { block: 0, text: "b".into() }).unwrap_err(),
            AssemblyError::InvalidBlockReference { block: 0 }
        ));
    }

    #[test]
    fn same_block_with_different_kind_is_rejected() {
        let mut a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::TextDelta { block: 0, text: "a".into() },
        ]);
        assert!(matches!(
            a.push(ProviderEvent::ReasoningDelta { block: 0, text: "b".into() }).unwrap_err(),
            AssemblyError::BlockKindMismatch { block: 0 }
        ));
    }

    #[test]
    fn invalid_tool_call_json_is_rejected() {
        let mut a = ResponseAssembler::new();
        for e in [
            ProviderEvent::ResponseStarted,
            ProviderEvent::ToolCallStarted { block: 0, id: "c1".into(), name: "t".into() },
            ProviderEvent::ToolCallArgumentsDelta { block: 0, json: "{\"broken".into() },
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
        ] {
            let _ = a.push(e);
        }
        match a.finalize() {
            Assembled::Invalid { error } => {
                assert!(matches!(error, AssemblyError::InvalidToolCallArguments { block: 0, .. }))
            }
            other => panic!("expected invalid, got {other:?}"),
        }
    }

    #[test]
    fn tool_call_without_argument_deltas_uses_empty_object() {
        let a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::ToolCallStarted { block: 0, id: "c1".into(), name: "t".into() },
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
        ]);
        match a.finalize() {
            Assembled::Complete { blocks, .. } => match &blocks[0] {
                ContentBlock::ToolCall { arguments, .. } => {
                    assert_eq!(arguments, &serde_json::json!({}))
                }
                other => panic!("unexpected block: {other:?}"),
            },
            other => panic!("expected complete, got {other:?}"),
        }
    }

    #[test]
    fn length_with_closed_text_blocks_is_truncated() {
        let a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::TextDelta { block: 0, text: "partial answer".into() },
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Length },
        ]);
        assert!(matches!(a.finalize(), Assembled::Truncated { .. }));
    }

    #[test]
    fn length_with_tool_call_blocks_is_invalid() {
        let a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::ToolCallStarted { block: 0, id: "c1".into(), name: "t".into() },
            ProviderEvent::ToolCallArgumentsDelta { block: 0, json: "{}".into() },
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Length },
        ]);
        match a.finalize() {
            Assembled::Invalid { error } => {
                assert!(matches!(error, AssemblyError::TruncatedWithToolCalls { .. }))
            }
            other => panic!("expected invalid, got {other:?}"),
        }
    }

    #[test]
    fn stream_end_without_completion_is_invalid() {
        let a = assembler_with(vec![ProviderEvent::ResponseStarted]);
        assert!(matches!(
            a.finalize(),
            Assembled::Invalid { error: AssemblyError::EndedWithoutCompletion }
        ));
    }

    #[test]
    fn later_usage_wins() {
        let a = assembler_with(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::UsageUpdated(Usage { input_tokens: 1, output_tokens: 1, cached_input_tokens: None }),
            ProviderEvent::UsageUpdated(Usage { input_tokens: 9, output_tokens: 2, cached_input_tokens: Some(3) }),
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
        ]);
        match a.finalize() {
            Assembled::Complete { usage: Some(u), .. } => {
                assert_eq!(u.input_tokens, 9);
                assert_eq!(u.cached_input_tokens, Some(3));
            }
            other => panic!("expected complete, got {other:?}"),
        }
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core assembler`
Expected: 编译失败。

- [ ] **Step 3: 实现 `assembler.rs`(整体替换,SPEC §6.4 + §4.4)**

```rust
use crate::ids::ToolCallId;
use crate::message::{ContentBlock, FinishReason, Usage};
use crate::provider::ProviderEvent;

#[derive(Clone, Debug, PartialEq)]
pub enum AssemblyError {
    DoubleStart,
    EventBeforeStart,
    EventAfterCompleted,
    InvalidBlockReference { block: u32 },
    BlockKindMismatch { block: u32 },
    InvalidToolCallArguments { block: u32, raw: String },
    TruncatedWithToolCalls,
    EndedWithoutCompletion,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Assembled {
    Complete {
        blocks: Vec<ContentBlock>,
        usage: Option<Usage>,
        finish_reason: FinishReason,
    },
    Truncated {
        blocks: Vec<ContentBlock>,
        usage: Option<Usage>,
    },
    Invalid {
        error: AssemblyError,
    },
}

#[derive(Debug, Clone, PartialEq)]
enum OpenKind {
    None,
    Text,
    Reasoning,
    ToolCall { id: String, name: String, json: String },
}

#[derive(Debug)]
enum Slot {
    Current,
    New,
}

#[derive(Debug, Default)]
pub struct ResponseAssembler {
    started: bool,
    finish_reason: Option<FinishReason>,
    blocks: Vec<ContentBlock>,
    open_index: Option<u32>,
    open_kind: OpenKind,
    usage: Option<Usage>,
}

impl ResponseAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, event: ProviderEvent) -> Result<(), AssemblyError> {
        if self.finish_reason.is_some() {
            return Err(AssemblyError::EventAfterCompleted);
        }
        match event {
            ProviderEvent::ResponseStarted => {
                if self.started {
                    return Err(AssemblyError::DoubleStart);
                }
                self.started = true;
                Ok(())
            }
            ProviderEvent::TextDelta { block, text } => {
                self.require_started()?;
                match self.slot(block)? {
                    Slot::Current => match &self.open_kind {
                        OpenKind::Text => {
                            if let Some(ContentBlock::Text { text: t }) = self.blocks.last_mut() {
                                t.push_str(&text);
                            }
                            Ok(())
                        }
                        _ => Err(AssemblyError::BlockKindMismatch { block }),
                    },
                    Slot::New => {
                        self.close_open_block()?;
                        self.open_index = Some(block);
                        self.open_kind = OpenKind::Text;
                        self.blocks.push(ContentBlock::Text { text });
                        Ok(())
                    }
                }
            }
            ProviderEvent::ReasoningDelta { block, text } => {
                self.require_started()?;
                match self.slot(block)? {
                    Slot::Current => match &mut self.open_kind {
                        OpenKind::Reasoning => {
                            if let Some(ContentBlock::Reasoning { text: t, .. }) = self.blocks.last_mut() {
                                t.push_str(&text);
                            }
                            Ok(())
                        }
                        _ => Err(AssemblyError::BlockKindMismatch { block }),
                    },
                    Slot::New => {
                        self.close_open_block()?;
                        self.open_index = Some(block);
                        self.open_kind = OpenKind::Reasoning;
                        self.blocks.push(ContentBlock::Reasoning { text, provider_state: None });
                        Ok(())
                    }
                }
            }
            ProviderEvent::ToolCallStarted { block, id, name } => {
                self.require_started()?;
                match self.slot(block)? {
                    Slot::Current => Err(AssemblyError::BlockKindMismatch { block }),
                    Slot::New => {
                        self.close_open_block()?;
                        self.open_index = Some(block);
                        self.open_kind = OpenKind::ToolCall { id, name, json: String::new() };
                        Ok(())
                    }
                }
            }
            ProviderEvent::ToolCallArgumentsDelta { block, json } => {
                self.require_started()?;
                match self.slot(block)? {
                    Slot::Current => match &mut self.open_kind {
                        OpenKind::ToolCall { json: buf, .. } => {
                            buf.push_str(&json);
                            Ok(())
                        }
                        _ => Err(AssemblyError::BlockKindMismatch { block }),
                    },
                    Slot::New => Err(AssemblyError::InvalidBlockReference { block }),
                }
            }
            ProviderEvent::UsageUpdated(usage) => {
                self.require_started()?;
                self.usage = Some(usage);
                Ok(())
            }
            ProviderEvent::ResponseCompleted { finish_reason } => {
                self.require_started()?;
                self.close_open_block()?;
                self.finish_reason = Some(finish_reason);
                Ok(())
            }
        }
    }

    pub fn finalize(self) -> Assembled {
        let Some(finish_reason) = self.finish_reason else {
            return Assembled::Invalid { error: AssemblyError::EndedWithoutCompletion };
        };
        let has_tool_call = self
            .blocks
            .iter()
            .any(|b| matches!(b, ContentBlock::ToolCall { .. }));
        match finish_reason {
            FinishReason::Length if has_tool_call => Assembled::Invalid {
                error: AssemblyError::TruncatedWithToolCalls,
            },
            FinishReason::Length => Assembled::Truncated { blocks: self.blocks, usage: self.usage },
            reason => Assembled::Complete {
                blocks: self.blocks,
                usage: self.usage,
                finish_reason: reason,
            },
        }
    }

    fn require_started(&self) -> Result<(), AssemblyError> {
        if self.started {
            Ok(())
        } else {
            Err(AssemblyError::EventBeforeStart)
        }
    }

    fn slot(&self, block: u32) -> Result<Slot, AssemblyError> {
        match self.open_index {
            Some(current) if current == block => Ok(Slot::Current),
            Some(current) if current > block => Err(AssemblyError::InvalidBlockReference { block }),
            _ => Ok(Slot::New),
        }
    }

    fn close_open_block(&mut self) -> Result<(), AssemblyError> {
        let kind = std::mem::replace(&mut self.open_kind, OpenKind::None);
        let index = self.open_index;
        self.open_index = None;
        if let OpenKind::ToolCall { id, name, json } = kind {
            let arguments = if json.trim().is_empty() {
                serde_json::Value::Object(Default::default())
            } else {
                serde_json::from_str(&json).map_err(|_| AssemblyError::InvalidToolCallArguments {
                    block: index.unwrap_or(0),
                    raw: json,
                })?
            };
            self.blocks.push(ContentBlock::ToolCall {
                id: ToolCallId::from(id),
                name,
                arguments,
            });
        }
        Ok(())
    }
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core assembler`
Expected: 12 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/assembler.rs
git commit -m "feat(core): deterministic response assembler"
```

---

### Task 9: 消息链投影与校验

**Files:**
- Modify: `crates/kaynine-core/src/chain.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试(SPEC §14.1 悬空 Tool Call)**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    fn user(text: &str) -> Message {
        Message::User {
            blocks: vec![ContentBlock::Text { text: text.into() }],
        }
    }

    fn assistant_with_calls(ids: &[&str]) -> Message {
        Message::Assistant {
            blocks: ids
                .iter()
                .map(|id| ContentBlock::ToolCall {
                    id: ToolCallId::from(*id),
                    name: "t".into(),
                    arguments: serde_json::json!({}),
                })
                .collect(),
            finish_reason: FinishReason::Stop,
            truncated: false,
        }
    }

    fn results(ids: &[&str]) -> Message {
        Message::ToolResult {
            results: ids
                .iter()
                .map(|id| ToolResultPayload {
                    call_id: ToolCallId::from(*id),
                    is_error: false,
                    text: "ok".into(),
                })
                .collect(),
        }
    }

    #[test]
    fn projects_valid_chain_in_order() {
        let history = vec![user("q"), assistant_with_calls(&["c1", "c2"]), results(&["c1", "c2"])];
        let projected = project_and_validate(&history).unwrap();
        assert_eq!(projected.len(), 3);
        assert!(matches!(projected[0], ModelMessage::User { .. }));
        assert!(matches!(projected[2], ModelMessage::ToolResults { .. }));
    }

    #[test]
    fn rejects_dangling_tool_call_at_end() {
        let history = vec![user("q"), assistant_with_calls(&["c1"])];
        assert!(matches!(
            project_and_validate(&history),
            Err(ChainError::DanglingToolCall { call_id }) if call_id == ToolCallId::from("c1")
        ));
    }

    #[test]
    fn rejects_dangling_tool_call_before_next_assistant() {
        let history = vec![
            user("q"),
            assistant_with_calls(&["c1"]),
            results(&["c1"]),
            assistant_with_calls(&["c2"]),
            results(&["c2"]),
            assistant_with_calls(&["c3"]),
            results(&["c3"]),
            assistant_with_calls(&["c4"]),
        ];
        assert!(matches!(
            project_and_validate(&history),
            Err(ChainError::DanglingToolCall { call_id }) if call_id == ToolCallId::from("c4")
        ));
    }

    #[test]
    fn rejects_unexpected_tool_result() {
        let history = vec![user("q"), assistant_with_calls(&["c1"]), results(&["c1", "c2"])];
        assert!(matches!(
            project_and_validate(&history),
            Err(ChainError::UnexpectedToolResult { call_id }) if call_id == ToolCallId::from("c2")
        ));
    }

    #[test]
    fn rejects_out_of_order_results() {
        let history = vec![
            user("q"),
            assistant_with_calls(&["c1", "c2"]),
            results(&["c2", "c1"]),
        ];
        assert!(matches!(
            project_and_validate(&history),
            Err(ChainError::ToolResultOrderMismatch { position: 0, .. })
        ));
    }

    #[test]
    fn rejects_missing_results_in_batch() {
        let history = vec![user("q"), assistant_with_calls(&["c1", "c2"]), results(&["c1"])];
        assert!(matches!(
            project_and_validate(&history),
            Err(ChainError::DanglingToolCall { call_id }) if call_id == ToolCallId::from("c2")
        ));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core chain`
Expected: 编译失败。

- [ ] **Step 3: 实现 `chain.rs`(整体替换,SPEC §5.4 + §6.3)**

```rust
use crate::error::RunFailureReason;
use crate::ids::ToolCallId;
use crate::message::{ContentBlock, Message};
use crate::provider::ModelMessage;

#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum ChainError {
    #[error("dangling tool call {call_id}")]
    DanglingToolCall { call_id: ToolCallId },
    #[error("unexpected tool result {call_id}")]
    UnexpectedToolResult { call_id: ToolCallId },
    #[error("tool result order mismatch at position {position}")]
    ToolResultOrderMismatch { position: usize },
}

impl From<ChainError> for RunFailureReason {
    fn from(_: ChainError) -> Self {
        RunFailureReason::Internal
    }
}

pub fn project_and_validate(history: &[Message]) -> Result<Vec<ModelMessage>, ChainError> {
    let mut projected: Vec<ModelMessage> = Vec::new();
    let mut pending: Vec<ToolCallId> = Vec::new();

    for message in history {
        match message {
            Message::User { blocks } => projected.push(ModelMessage::User { blocks: blocks.clone() }),
            Message::Assistant { blocks, .. } => {
                if let Some(call_id) = pending.first() {
                    return Err(ChainError::DanglingToolCall { call_id: call_id.clone() });
                }
                projected.push(ModelMessage::Assistant { blocks: blocks.clone() });
                pending = blocks
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::ToolCall { id, .. } => Some(id.clone()),
                        _ => None,
                    })
                    .collect();
            }
            Message::ToolResult { results } => {
                if results.len() != pending.len() {
                    let satisfied: std::collections::HashSet<&ToolCallId> =
                        results.iter().map(|r| &r.call_id).collect();
                    if let Some(call_id) = pending.iter().find(|id| !satisfied.contains(id)) {
                        return Err(ChainError::DanglingToolCall { call_id: call_id.clone() });
                    }
                    return Err(ChainError::UnexpectedToolResult {
                        call_id: results.last().unwrap().call_id.clone(),
                    });
                }
                for (position, (result, expected)) in results.iter().zip(pending.iter()).enumerate() {
                    if result.call_id != *expected {
                        return Err(ChainError::ToolResultOrderMismatch { position });
                    }
                }
                projected.push(ModelMessage::ToolResults { results: results.clone() });
                pending.clear();
            }
            Message::Summary { .. } => {}
        }
    }

    if let Some(call_id) = pending.first() {
        return Err(ChainError::DanglingToolCall { call_id: call_id.clone() });
    }
    Ok(projected)
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core chain`
Expected: 6 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/chain.rs
git commit -m "feat(core): chain projection with dangling tool call validation"
```

---

### Task 10: 预算决策

**Files:**
- Modify: `crates/kaynine-core/src/budget.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试(SPEC §10 公式)**

```rust
#[cfg(test)]
mod tests {
    use super::*;

    fn caps(context_tokens: u32) -> ModelCapabilities {
        ModelCapabilities {
            context_tokens,
            max_output_tokens: 8_192,
            supports_tools: true,
            supports_images: true,
            supports_reasoning: true,
        }
    }

    fn policy() -> BudgetPolicy {
        BudgetPolicy {
            reserved_output_tokens: 10_000,
            extra_safety_margin_tokens: 1_000,
        }
    }

    fn measurement(tokens: u64, margin: u64) -> TokenMeasurement {
        TokenMeasurement {
            input_tokens: tokens,
            source: TokenMeasurementSource::Heuristic,
            safety_margin_tokens: margin,
        }
    }

    #[test]
    fn within_budget_when_formula_holds() {
        let verdict = evaluate(&caps(200_000), &measurement(100_000, 500), &policy());
        match verdict {
            BudgetVerdict::Within { available_tokens } => {
                assert_eq!(available_tokens, 200_000 - 10_000 - 1_000 - 500);
            }
            other => panic!("expected within, got {other:?}"),
        }
    }

    #[test]
    fn exceeds_when_input_plus_reservations_overflow_window() {
        let verdict = evaluate(&caps(200_000), &measurement(189_001, 0), &policy());
        match verdict {
            BudgetVerdict::Exceeded { measured_tokens, available_tokens, source } => {
                assert_eq!(measured_tokens, 189_001);
                assert_eq!(available_tokens, 189_000);
                assert_eq!(source, TokenMeasurementSource::Heuristic);
            }
            other => panic!("expected exceeded, got {other:?}"),
        }
    }

    #[test]
    fn saturates_when_reservations_exceed_window() {
        let verdict = evaluate(&caps(1_000), &measurement(0, 0), &policy());
        assert!(matches!(verdict, BudgetVerdict::Exceeded { .. }));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core budget`
Expected: 编译失败。

- [ ] **Step 3: 实现 `budget.rs`(整体替换)**

```rust
use crate::provider::{ModelCapabilities, TokenMeasurement, TokenMeasurementSource};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetPolicy {
    pub reserved_output_tokens: u64,
    pub extra_safety_margin_tokens: u64,
}

impl Default for BudgetPolicy {
    fn default() -> Self {
        Self {
            reserved_output_tokens: 16_384,
            extra_safety_margin_tokens: 1_024,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetVerdict {
    Within { available_tokens: u64 },
    Exceeded { measured_tokens: u64, available_tokens: u64, source: TokenMeasurementSource },
}

pub fn evaluate(
    capabilities: &ModelCapabilities,
    measurement: &TokenMeasurement,
    policy: &BudgetPolicy,
) -> BudgetVerdict {
    let margin = measurement.safety_margin_tokens.saturating_add(policy.extra_safety_margin_tokens);
    let reservations = policy.reserved_output_tokens.saturating_add(margin);
    let window = capabilities.context_tokens as u64;
    let available_tokens = window.saturating_sub(reservations);
    if measurement.input_tokens.saturating_add(reservations) <= window {
        BudgetVerdict::Within { available_tokens }
    } else {
        BudgetVerdict::Exceeded {
            measured_tokens: measurement.input_tokens,
            available_tokens,
            source: measurement.source,
        }
    }
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core budget`
Expected: 3 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/budget.rs
git commit -m "feat(core): context budget evaluation"
```

---

### Task 11: 测试替身

**Files:**
- Modify: `crates/kaynine-core/src/testing.rs`(整体替换占位)

- [ ] **Step 1: 写失败测试**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{RunId, SessionId, ToolCallId, TurnId};
    use crate::message::FinishReason;
    use crate::provider::{ModelCapabilities, ModelRequest};

    fn request() -> ModelRequest {
        ModelRequest {
            model: ModelId::from("test-model"),
            system_prompt: String::new(),
            messages: Vec::new(),
            tools: Vec::new(),
            reasoning: crate::provider::ReasoningLevel::Off,
            generation: crate::provider::GenerationOptions::default(),
            provider_options: serde_json::Value::Null,
        }
    }

    #[tokio::test]
    async fn fake_provider_replays_scripted_events_in_order() {
        let provider = FakeProvider::new(ModelCapabilities {
            context_tokens: 100_000,
            max_output_tokens: 4_096,
            supports_tools: true,
            supports_images: true,
            supports_reasoning: true,
        });
        provider.push_events(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::TextDelta { block: 0, text: "hi".into() },
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
        ]);
        provider.push_error(ProviderError::Network("boom".into()));

        let cancel = CancellationToken::new();
        let creds = FakeCredentialProvider::default();
        let mut stream = provider
            .stream(request(), &creds, cancel.clone())
            .await
            .unwrap();
        use futures::StreamExt;
        let first = stream.next().await.unwrap().unwrap();
        assert!(matches!(first, ProviderEvent::ResponseStarted));
        let second = stream.next().await.unwrap().unwrap();
        assert!(matches!(second, ProviderEvent::TextDelta { text, .. } if text == "hi"));

        assert_eq!(provider.requests().len(), 1);

        let mut second_stream = provider.stream(request(), &creds, cancel).await.unwrap();
        assert!(matches!(
            second_stream.next().await.unwrap().unwrap_err(),
            ProviderError::Network(_)
        ));
    }

    #[tokio::test]
    async fn fake_token_counter_uses_estimator() {
        let counter = FakeTokenCounter::fixed(42);
        let cancel = CancellationToken::new();
        let creds = FakeCredentialProvider::default();
        let m = counter.count_input(&request(), &creds, cancel).await.unwrap();
        assert_eq!(m.input_tokens, 42);
        assert_eq!(m.source, TokenMeasurementSource::Heuristic);
    }

    #[tokio::test]
    async fn echo_tool_returns_arguments() {
        let tool = ScriptedTool::echo("echo");
        let ctx = ToolContext {
            session_id: SessionId::from("s"),
            run_id: RunId::from("r"),
            turn_id: TurnId::from("t"),
            call_id: ToolCallId::from("c1"),
        };
        let prepared = tool.prepare(serde_json::json!({"a": 1}), &ctx).await.unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let out = tool
            .execute(
                prepared,
                ToolExecutionContext { cancel: CancellationToken::new(), progress: tx },
            )
            .await
            .unwrap();
        assert_eq!(out.text, "{\"a\":1}");
    }

    #[tokio::test]
    async fn cancel_aware_tool_returns_cancelled_error() {
        let tool = ScriptedTool::cancel_aware_sleep("slow", std::time::Duration::from_secs(30));
        let ctx = ToolContext {
            session_id: SessionId::from("s"),
            run_id: RunId::from("r"),
            turn_id: TurnId::from("t"),
            call_id: ToolCallId::from("c1"),
        };
        let prepared = tool.prepare(serde_json::json!({}), &ctx).await.unwrap();
        let cancel = CancellationToken::new();
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        cancel.cancel();
        let result = tool
            .execute(prepared, ToolExecutionContext { cancel, progress: tx })
            .await;
        assert!(matches!(result, Err(ToolError::Cancelled)));
    }
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core testing`
Expected: 编译失败。

- [ ] **Step 3: 实现 `testing.rs`(整体替换)**

```rust
use crate::error::{CredentialError, ProviderError, ToolError};
use crate::ids::{ModelId, ProviderId};
use crate::provider::{
    CredentialProvider, CredentialRequest, Credentials, ModelCapabilities, ModelProvider,
    ModelRequest, ProviderEvent, ProviderStream, ReasoningLevel, TokenCounter,
    TokenMeasurement, TokenMeasurementSource,
};
use crate::tool::{
    Concurrency, PreparedToolCall, Tool, ToolContext, ToolExecutionContext, ToolOutput, ToolSpec,
};
use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::StreamExt;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub enum ScriptedResponse {
    Events(Vec<ProviderEvent>),
    EventsThenHang(Vec<ProviderEvent>),
    EventsThenError(Vec<ProviderEvent>, ProviderError),
    Error(ProviderError),
    Hang,
}

pub struct FakeProvider {
    pub id: ProviderId,
    pub capabilities: ModelCapabilities,
    scripts: Mutex<VecDeque<ScriptedResponse>>,
    requests: Mutex<Vec<ModelRequest>>,
}

impl FakeProvider {
    pub fn new(capabilities: ModelCapabilities) -> Self {
        Self {
            id: ProviderId::from("fake"),
            capabilities,
            scripts: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
        }
    }

    pub fn push_events(&self, events: Vec<ProviderEvent>) {
        self.scripts.lock().unwrap().push_back(ScriptedResponse::Events(events));
    }

    pub fn push_events_then_hang(&self, events: Vec<ProviderEvent>) {
        self.scripts.lock().unwrap().push_back(ScriptedResponse::EventsThenHang(events));
    }

    pub fn push_events_then_error(&self, events: Vec<ProviderEvent>, error: ProviderError) {
        self.scripts.lock().unwrap().push_back(ScriptedResponse::EventsThenError(events, error));
    }

    pub fn push_error(&self, error: ProviderError) {
        self.scripts.lock().unwrap().push_back(ScriptedResponse::Error(error));
    }

    pub fn push_hang(&self) {
        self.scripts.lock().unwrap().push_back(ScriptedResponse::Hang);
    }

    pub fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl ModelProvider for FakeProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }

    async fn capabilities(
        &self,
        _model: &ModelId,
        _credentials: &dyn CredentialProvider,
        _cancel: CancellationToken,
    ) -> Result<ModelCapabilities, ProviderError> {
        Ok(self.capabilities)
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _credentials: &dyn CredentialProvider,
        _cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        self.requests.lock().unwrap().push(request);
        let script = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| ScriptedResponse::Error(ProviderError::Unknown("no scripted response".into())));
        let stream = match script {
            ScriptedResponse::Events(events) => {
                futures::stream::iter(events.into_iter().map(Ok).collect::<Vec<_>>()).boxed()
            }
            ScriptedResponse::EventsThenHang(events) => futures::stream::iter(
                events.into_iter().map(Ok).collect::<Vec<_>>(),
            )
            .chain(futures::stream::pending())
            .boxed(),
            ScriptedResponse::EventsThenError(events, error) => {
                let mut items: Vec<Result<ProviderEvent, ProviderError>> =
                    events.into_iter().map(Ok).collect();
                items.push(Err(error));
                futures::stream::iter(items).boxed()
            }
            ScriptedResponse::Error(error) => return Err(error),
            ScriptedResponse::Hang => futures::stream::pending().boxed(),
        };
        Ok(stream)
    }
}

pub struct FakeTokenCounter {
    pub estimator: Arc<dyn Fn(&ModelRequest) -> u64 + Send + Sync>,
    pub source: TokenMeasurementSource,
}

impl FakeTokenCounter {
    pub fn fixed(tokens: u64) -> Self {
        Self {
            estimator: Arc::new(move |_| tokens),
            source: TokenMeasurementSource::Heuristic,
        }
    }
}

#[async_trait]
impl TokenCounter for FakeTokenCounter {
    async fn count_input(
        &self,
        request: &ModelRequest,
        _credentials: &dyn CredentialProvider,
        _cancel: CancellationToken,
    ) -> Result<TokenMeasurement, ProviderError> {
        Ok(TokenMeasurement {
            input_tokens: (self.estimator)(request),
            source: self.source,
            safety_margin_tokens: 0,
        })
    }
}

#[derive(Default)]
pub struct FakeCredentialProvider {
    pub resolve_calls: AtomicUsize,
}

#[async_trait]
impl CredentialProvider for FakeCredentialProvider {
    async fn resolve(&self, _request: CredentialRequest) -> Result<Credentials, CredentialError> {
        self.resolve_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Credentials::default())
    }
}

type ToolBehavior =
    Arc<dyn Fn(PreparedToolCall, ToolExecutionContext) -> BoxFuture<'static, Result<ToolOutput, ToolError>> + Send + Sync>;

pub struct ScriptedTool {
    spec: ToolSpec,
    behavior: ToolBehavior,
}

impl ScriptedTool {
    pub fn echo(name: &str) -> Self {
        Self::with_behavior(name, |call, _ctx| {
            Box::pin(async move {
                Ok(ToolOutput { is_error: false, text: call.arguments.to_string() })
            })
        })
    }

    pub fn failing(name: &str, message: &str) -> Self {
        let message = message.to_string();
        Self::with_behavior(name, move |_call, _ctx| {
            let message = message.clone();
            Box::pin(async move { Err(ToolError::Execution(message)) })
        })
    }

    pub fn cancel_aware_sleep(name: &str, duration: std::time::Duration) -> Self {
        Self::with_behavior(name, move |_call, ctx| {
            let duration = duration;
            Box::pin(async move {
                tokio::select! {
                    _ = ctx.cancel.cancelled() => Err(ToolError::Cancelled),
                    _ = tokio::time::sleep(duration) => Ok(ToolOutput {
                        is_error: false,
                        text: "done".into(),
                    }),
                }
            })
        })
    }

    pub fn with_behavior<F>(name: &str, behavior: F) -> Self
    where
        F: Fn(PreparedToolCall, ToolExecutionContext) -> BoxFuture<'static, Result<ToolOutput, ToolError>>
            + Send
            + Sync
            + 'static,
    {
        Self {
            spec: ToolSpec {
                name: name.into(),
                description: "scripted test tool".into(),
                parameters_schema: serde_json::json!({"type": "object"}),
                concurrency: Concurrency::Sequential,
            },
            behavior: Arc::new(behavior),
        }
    }
}

#[async_trait]
impl Tool for ScriptedTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    async fn prepare(
        &self,
        arguments: serde_json::Value,
        context: &ToolContext,
    ) -> Result<PreparedToolCall, ToolError> {
        Ok(PreparedToolCall {
            call_id: context.call_id.clone(),
            name: self.spec.name.clone(),
            arguments,
            capabilities: Vec::new(),
        })
    }

    async fn execute(
        &self,
        call: PreparedToolCall,
        context: ToolExecutionContext,
    ) -> Result<ToolOutput, ToolError> {
        (self.behavior)(call, context).await
    }
}
```

- [ ] **Step 4: 运行测试确认通过**

Run: `cargo test -p kaynine-core testing`
Expected: 4 passed。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/testing.rs
git commit -m "feat(core): fake provider, token counter, credential provider, scripted tool"
```

---

### Task 12: Agent Loop

**Files:**
- Modify: `crates/kaynine-core/src/agent_loop.rs`(整体替换占位)
- Create: `crates/kaynine-core/tests/agent_loop.rs`

- [ ] **Step 1: 写失败的集成测试 `crates/kaynine-core/tests/agent_loop.rs`(完整文件)**

```rust
use kaynine_core::agent_loop::{run_agent_loop, LoopOutcome, LoopParams};
use kaynine_core::budget::BudgetPolicy;
use kaynine_core::error::{ProviderError, RunFailureReason};
use kaynine_core::event::{EventEnvelope, RealtimeEvent};
use kaynine_core::ids::{BranchId, ModelId, RunId, SessionId, ToolCallId};
use kaynine_core::message::{ContentBlock, FinishReason, Message};
use kaynine_core::provider::{
    GenerationOptions, ModelCapabilities, ModelMessage, ProviderEvent, ReasoningLevel,
};
use kaynine_core::testing::{
    FakeCredentialProvider, FakeProvider, FakeTokenCounter, ScriptedResponse, ScriptedTool,
};
use kaynine_core::tool::Tool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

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
        ProviderEvent::TextDelta { block: 0, text: text.into() },
        ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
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
    events.push(ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop });
    events
}

struct Harness {
    provider: Arc<FakeProvider>,
    cancel: CancellationToken,
    events_rx: mpsc::Receiver<EventEnvelope<RealtimeEvent>>,
}

async fn drive(
    provider_scripts: Vec<ScriptedResponse>,
    tools: Vec<Arc<dyn Tool>>,
    history: Vec<Message>,
) -> (LoopOutcome, Harness, Vec<EventEnvelope<RealtimeEvent>>) {
    let provider = Arc::new(FakeProvider::new(caps()));
    for script in provider_scripts {
        match script {
            ScriptedResponse::Events(events) => provider.push_events(events),
            ScriptedResponse::EventsThenHang(events) => provider.push_events_then_hang(events),
            ScriptedResponse::EventsThenError(events, error) => {
                provider.push_events_then_error(events, error)
            }
            ScriptedResponse::Error(error) => provider.push_error(error),
            ScriptedResponse::Hang => provider.push_hang(),
        }
    }
    let (events_tx, events_rx) = mpsc::channel(1024);
    let cancel = CancellationToken::new();
    let params = LoopParams {
        session_id: SessionId::from("s1"),
        branch_id: BranchId::from("b1"),
        run_id: RunId::from("r1"),
        provider: provider.clone(),
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools,
        model: ModelId::from("test-model"),
        reasoning: ReasoningLevel::Off,
        generation: GenerationOptions::default(),
        capabilities: caps(),
        system_prompt: "system".into(),
        history,
        provider_options: serde_json::Value::Null,
        budget: BudgetPolicy {
            reserved_output_tokens: 8_192,
            extra_safety_margin_tokens: 1_024,
        },
        events: events_tx,
        cancel: cancel.clone(),
        max_turns: Some(10),
    };
    let outcome = run_agent_loop(params).await;
    let harness = Harness {
        provider,
        cancel,
        events_rx,
    };
    let mut collected = Vec::new();
    while let Ok(env) = harness.events_rx.try_recv() {
        collected.push(env);
    }
    (outcome, harness, collected)
}

#[tokio::test]
async fn single_turn_completes_without_tools() {
    let (outcome, harness, events) = drive(
        vec![ScriptedResponse::Events(text_events("答案"))],
        vec![],
        vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "问".into() }],
        }],
    )
    .await;
    match &outcome {
        LoopOutcome::Completed { messages } => {
            assert_eq!(messages.len(), 1);
            assert!(matches!(&messages[0],
                Message::Assistant { blocks, finish_reason: FinishReason::Stop, truncated: false }
                if matches!(&blocks[0], ContentBlock::Text { text } if text == "答案")));
        }
        other => panic!("expected completed, got {other:?}"),
    }
    assert_eq!(harness.provider.requests().len(), 1);
    assert_eq!(harness.provider.requests()[0].system_prompt, "system");
    let kinds: Vec<&str> = events
        .iter()
        .map(|e| match &e.payload {
            RealtimeEvent::RunStarted => "run_started",
            RealtimeEvent::TurnStarted { .. } => "turn_started",
            RealtimeEvent::TextDelta { .. } => "text_delta",
            RealtimeEvent::TurnCompleted { .. } => "turn_completed",
            RealtimeEvent::RunCompleted => "run_completed",
            _ => "other",
        })
        .collect();
    assert_eq!(
        kinds,
        vec!["run_started", "turn_started", "text_delta", "turn_completed", "run_completed"]
    );
    for (i, env) in events.iter().enumerate() {
        assert_eq!(env.run_seq, Some(i as u64 + 1));
        assert_eq!(env.run_id.as_ref().unwrap().as_ref(), "r1");
    }
}

#[tokio::test]
async fn multi_turn_tool_flow_appends_results_in_call_order() {
    let (outcome, harness, _events) = drive(
        vec![
            ScriptedResponse::Events(tool_call_events(&[
                ("c1", "echo", "{\"x\":1}"),
                ("c2", "echo", "{\"y\":2}"),
            ])),
            ScriptedResponse::Events(text_events("完成")),
        ],
        vec![Arc::new(ScriptedTool::echo("echo"))],
        vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "跑工具".into() }],
        }],
    )
    .await;
    match &outcome {
        LoopOutcome::Completed { messages } => {
            assert_eq!(messages.len(), 3);
            let results = match &messages[1] {
                Message::ToolResult { results } => results.clone(),
                other => panic!("expected tool result, got {other:?}"),
            };
            assert_eq!(results[0].call_id, ToolCallId::from("c1"));
            assert_eq!(results[1].call_id, ToolCallId::from("c2"));
            assert_eq!(results[0].text, "{\"x\":1}");
            assert!(!results[0].is_error);
        }
        other => panic!("expected completed, got {other:?}"),
    }
    let requests = harness.provider.requests();
    assert_eq!(requests.len(), 2);
    match &requests[1].messages[..] {
        [.., ModelMessage::ToolResults { results }] => {
            assert_eq!(results.len(), 2);
            assert_eq!(results[0].call_id, ToolCallId::from("c1"));
        }
        other => panic!("second request should end with tool results, got {other:?}"),
    }
}

#[tokio::test]
async fn truncated_text_persists_as_truncated_assistant() {
    let (outcome, _harness, _events) = drive(
        vec![ScriptedResponse::Events(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::TextDelta { block: 0, text: "半截".into() },
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Length },
        ])],
        vec![],
        vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
    )
    .await;
    match &outcome {
        LoopOutcome::Completed { messages } => {
            assert!(matches!(&messages[0],
                Message::Assistant { finish_reason: FinishReason::Length, truncated: true, .. }));
        }
        other => panic!("expected completed, got {other:?}"),
    }
}

#[tokio::test]
async fn invalid_tool_arguments_fail_run_without_execution() {
    let (outcome, harness, _events) = drive(
        vec![ScriptedResponse::Events(vec![
            ProviderEvent::ResponseStarted,
            ProviderEvent::ToolCallStarted { block: 0, id: "c1".into(), name: "echo".into() },
            ProviderEvent::ToolCallArgumentsDelta { block: 0, json: "{\"broken".into() },
            ProviderEvent::ResponseCompleted { finish_reason: FinishReason::Stop },
        ])],
        vec![Arc::new(ScriptedTool::echo("echo"))],
        vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
    )
    .await;
    match &outcome {
        LoopOutcome::Failed { reason, .. } => {
            assert!(matches!(reason, RunFailureReason::Provider(ProviderError::Protocol(_))))
        }
        other => panic!("expected failed, got {other:?}"),
    }
    assert_eq!(harness.provider.requests().len(), 1);
}

#[tokio::test]
async fn provider_error_before_semantic_output_fails_without_retry() {
    let (outcome, harness, _events) = drive(
        vec![ScriptedResponse::Error(ProviderError::Network("down".into()))],
        vec![],
        vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
    )
    .await;
    assert!(matches!(
        &outcome,
        LoopOutcome::Failed { reason: RunFailureReason::Provider(ProviderError::Network(_)), .. }
    ));
    assert_eq!(harness.provider.requests().len(), 1);
}

#[tokio::test]
async fn provider_error_after_semantic_output_fails_without_retry() {
    let (outcome, harness, _events) = drive(
        vec![ScriptedResponse::EventsThenError(
            vec![ProviderEvent::ResponseStarted,
                 ProviderEvent::TextDelta { block: 0, text: "部分".into() }],
            ProviderError::Network("mid-stream drop".into()),
        )],
        vec![],
        vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
    )
    .await;
    assert!(matches!(&outcome, LoopOutcome::Failed { .. }));
    assert_eq!(harness.provider.requests().len(), 1);
}

#[tokio::test]
async fn cancel_during_stream_discards_partial_text() {
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events_then_hang(vec![
        ProviderEvent::ResponseStarted,
        ProviderEvent::TextDelta { block: 0, text: "流式中".into() },
    ]);
    let (events_tx, mut events_rx) = mpsc::channel(1024);
    let cancel = CancellationToken::new();
    let cancel_for_task = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel_for_task.cancel();
    });
    let params = LoopParams {
        session_id: SessionId::from("s1"),
        branch_id: BranchId::from("b1"),
        run_id: RunId::from("r1"),
        provider: provider.clone(),
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools: vec![],
        model: ModelId::from("test-model"),
        reasoning: ReasoningLevel::Off,
        generation: GenerationOptions::default(),
        capabilities: caps(),
        system_prompt: String::new(),
        history: vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
        provider_options: serde_json::Value::Null,
        budget: BudgetPolicy::default(),
        events: events_tx,
        cancel: cancel.clone(),
        max_turns: Some(10),
    };
    let outcome = run_agent_loop(params).await;
    assert!(matches!(outcome, LoopOutcome::Cancelled { ref messages } if messages.is_empty()));
    let mut saw_text_delta = false;
    while let Ok(env) = events_rx.try_recv() {
        if matches!(env.payload, RealtimeEvent::TextDelta { .. }) {
            saw_text_delta = true;
        }
    }
    assert!(saw_text_delta);
}

#[tokio::test]
async fn cancel_during_tool_batch_synthesizes_results_in_call_order() {
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(tool_call_events(&[
        ("c1", "slow", "{}"),
        ("c2", "echo", "{}"),
    ]));
    let (events_tx, _events_rx) = mpsc::channel(1024);
    let cancel = CancellationToken::new();
    let cancel_for_task = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel_for_task.cancel();
    });
    let params = LoopParams {
        session_id: SessionId::from("s1"),
        branch_id: BranchId::from("b1"),
        run_id: RunId::from("r1"),
        provider: provider.clone(),
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools: vec![
            Arc::new(ScriptedTool::cancel_aware_sleep("slow", Duration::from_secs(30))),
            Arc::new(ScriptedTool::echo("echo")),
        ],
        model: ModelId::from("test-model"),
        reasoning: ReasoningLevel::Off,
        generation: GenerationOptions::default(),
        capabilities: caps(),
        system_prompt: String::new(),
        history: vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
        provider_options: serde_json::Value::Null,
        budget: BudgetPolicy::default(),
        events: events_tx,
        cancel: cancel.clone(),
        max_turns: Some(10),
    };
    let outcome = run_agent_loop(params).await;
    match &outcome {
        LoopOutcome::Cancelled { messages } => {
            let results = match messages.last() {
                Some(Message::ToolResult { results }) => results,
                other => panic!("expected tool result message, got {other:?}"),
            };
            assert_eq!(results.len(), 2);
            assert_eq!(results[0].call_id, ToolCallId::from("c1"));
            assert_eq!(results[1].call_id, ToolCallId::from("c2"));
            assert!(results[0].is_error);
            assert!(results[0].text.contains("cancelled"));
            assert!(results[1].is_error);
            assert!(results[1].text.contains("取消"));
        }
        other => panic!("expected cancelled, got {other:?}"),
    }
}

#[tokio::test]
async fn budget_exceeded_fails_before_provider_call() {
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(text_events("不应被调用"));
    let (events_tx, _events_rx) = mpsc::channel(1024);
    let params = LoopParams {
        session_id: SessionId::from("s1"),
        branch_id: BranchId::from("b1"),
        run_id: RunId::from("r1"),
        provider: provider.clone(),
        token_counter: Arc::new(FakeTokenCounter::fixed(500_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools: vec![],
        model: ModelId::from("test-model"),
        reasoning: ReasoningLevel::Off,
        generation: GenerationOptions::default(),
        capabilities: caps(),
        system_prompt: String::new(),
        history: vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
        provider_options: serde_json::Value::Null,
        budget: BudgetPolicy::default(),
        events: events_tx,
        cancel: CancellationToken::new(),
        max_turns: Some(10),
    };
    let outcome = run_agent_loop(params).await;
    match &outcome {
        LoopOutcome::Failed { reason, .. } => {
            assert!(matches!(reason, RunFailureReason::ContextBudgetExceeded { .. }))
        }
        other => panic!("expected failed, got {other:?}"),
    }
    assert!(provider.requests().is_empty());
}

#[tokio::test]
async fn capability_mismatch_fails_before_any_request() {
    let provider = Arc::new(FakeProvider::new(ModelCapabilities {
        context_tokens: 200_000,
        max_output_tokens: 8_192,
        supports_tools: false,
        supports_images: true,
        supports_reasoning: true,
    }));
    provider.push_events(text_events("不应被调用"));
    let (events_tx, _events_rx) = mpsc::channel(1024);
    let params = LoopParams {
        session_id: SessionId::from("s1"),
        branch_id: BranchId::from("b1"),
        run_id: RunId::from("r1"),
        provider: provider.clone(),
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools: vec![Arc::new(ScriptedTool::echo("echo"))],
        model: ModelId::from("test-model"),
        reasoning: ReasoningLevel::Off,
        generation: GenerationOptions::default(),
        capabilities: provider.capabilities,
        system_prompt: String::new(),
        history: vec![Message::User {
            blocks: vec![ContentBlock::Text { text: "q".into() }],
        }],
        provider_options: serde_json::Value::Null,
        budget: BudgetPolicy::default(),
        events: events_tx,
        cancel: CancellationToken::new(),
        max_turns: Some(10),
    };
    let outcome = run_agent_loop(params).await;
    match &outcome {
        LoopOutcome::Failed { reason, .. } => {
            assert!(matches!(reason, RunFailureReason::ModelCapabilityMismatch { requirement, .. } if requirement == "tools"))
        }
        other => panic!("expected failed, got {other:?}"),
    }
    assert!(provider.requests().is_empty());
}

#[tokio::test]
async fn dangling_tool_call_in_history_fails_before_provider_call() {
    let provider = Arc::new(FakeProvider::new(caps()));
    provider.push_events(text_events("不应被调用"));
    let (events_tx, _events_rx) = mpsc::channel(1024);
    let params = LoopParams {
        session_id: SessionId::from("s1"),
        branch_id: BranchId::from("b1"),
        run_id: RunId::from("r1"),
        provider: provider.clone(),
        token_counter: Arc::new(FakeTokenCounter::fixed(1_000)),
        credentials: Arc::new(FakeCredentialProvider::default()),
        tools: vec![],
        model: ModelId::from("test-model"),
        reasoning: ReasoningLevel::Off,
        generation: GenerationOptions::default(),
        capabilities: caps(),
        system_prompt: String::new(),
        history: vec![
            Message::User {
                blocks: vec![ContentBlock::Text { text: "q".into() }],
            },
            Message::Assistant {
                blocks: vec![ContentBlock::ToolCall {
                    id: ToolCallId::from("c1"),
                    name: "t".into(),
                    arguments: serde_json::json!({}),
                }],
                finish_reason: FinishReason::Stop,
                truncated: false,
            },
        ],
        provider_options: serde_json::Value::Null,
        budget: BudgetPolicy::default(),
        events: events_tx,
        cancel: CancellationToken::new(),
        max_turns: Some(10),
    };
    let outcome = run_agent_loop(params).await;
    assert!(matches!(&outcome, LoopOutcome::Failed { reason: RunFailureReason::Internal, .. }));
    assert!(provider.requests().is_empty());
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p kaynine-core --test agent_loop`
Expected: 编译失败(`run_agent_loop` 等不存在)。

- [ ] **Step 3: 实现 `agent_loop.rs`(整体替换,SPEC §7 + §5.4 + §8.5)**

```rust
use crate::assembler::{Assembled, ResponseAssembler};
use crate::budget::{evaluate, BudgetPolicy, BudgetVerdict};
use crate::chain::project_and_validate;
use crate::error::{ProviderError, RunFailureReason};
use crate::event::{EventEnvelope, RealtimeEvent};
use crate::ids::{BranchId, RunId, SessionId, TurnId};
use crate::message::{ContentBlock, FinishReason, Message, ToolResultPayload};
use crate::provider::{
    CredentialProvider, GenerationOptions, ModelCapabilities, ModelId, ModelMessage,
    ModelProvider, ModelRequest, ProviderEvent, ReasoningLevel, TokenCounter,
    validate_request_capabilities,
};
use crate::tool::{Tool, ToolContext, ToolExecutionContext, ToolProgress, ToolSpec};
use futures::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct LoopParams {
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub run_id: RunId,
    pub provider: Arc<dyn ModelProvider>,
    pub token_counter: Arc<dyn TokenCounter>,
    pub credentials: Arc<dyn CredentialProvider>,
    pub tools: Vec<Arc<dyn Tool>>,
    pub model: ModelId,
    pub reasoning: ReasoningLevel,
    pub generation: GenerationOptions,
    pub capabilities: ModelCapabilities,
    pub system_prompt: String,
    pub history: Vec<Message>,
    pub provider_options: serde_json::Value,
    pub budget: BudgetPolicy,
    pub events: mpsc::Sender<EventEnvelope<RealtimeEvent>>,
    pub cancel: CancellationToken,
    pub max_turns: Option<u32>,
}

pub enum LoopOutcome {
    Completed { messages: Vec<Message> },
    Failed { reason: RunFailureReason, messages: Vec<Message> },
    Cancelled { messages: Vec<Message> },
}

const CANCELLED_BEFORE_START_TEXT: &str = "工具在执行前被取消";

pub async fn run_agent_loop(params: LoopParams) -> LoopOutcome {
    let seq = Arc::new(AtomicU64::new(0));
    let mut produced: Vec<Message> = Vec::new();

    let chain = match project_and_validate(&params.history) {
        Ok(chain) => chain,
        Err(error) => {
            tracing::warn!(?error, "chain validation failed");
            return finish(&params, &seq, LoopOutcome::Failed {
                reason: RunFailureReason::Internal,
                messages: produced,
            })
            .await;
        }
    };

    let specs: Vec<ToolSpec> = params.tools.iter().map(|t| t.spec()).collect();
    emit(&params, &seq, RealtimeEvent::RunStarted).await;

    let mut chain = chain;
    let outcome = drive_turns(&params, &seq, &specs, chain, &mut produced).await;

    finish(&params, &seq, outcome).await
}

async fn drive_turns(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    specs: &[ToolSpec],
    mut chain: Vec<ModelMessage>,
    produced: &mut Vec<Message>,
) -> LoopOutcome {
    let mut turn: u32 = 0;
    loop {
        turn += 1;
        if let Some(max) = params.max_turns {
            if turn > max {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Internal,
                    messages: std::mem::take(produced),
                };
            }
        }

        let request = ModelRequest {
            model: params.model.clone(),
            system_prompt: params.system_prompt.clone(),
            messages: chain.clone(),
            tools: specs.to_vec(),
            reasoning: params.reasoning,
            generation: params.generation.clone(),
            provider_options: params.provider_options.clone(),
        };

        if let Err(reason) = validate_request_capabilities(&params.provider.id(), &request, &params.capabilities) {
            return LoopOutcome::Failed { reason, messages: std::mem::take(produced) };
        }

        let measurement = match params
            .token_counter
            .count_input(&request, params.credentials.as_ref(), params.cancel.clone())
            .await
        {
            Ok(m) => m,
            Err(ProviderError::Cancelled) => {
                return LoopOutcome::Cancelled { messages: std::mem::take(produced) }
            }
            Err(error) => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(error),
                    messages: std::mem::take(produced),
                }
            }
        };

        if let BudgetVerdict::Exceeded { measured_tokens, available_tokens, source } =
            evaluate(&params.capabilities, &measurement, &params.budget)
        {
            return LoopOutcome::Failed {
                reason: RunFailureReason::ContextBudgetExceeded {
                    measured_tokens,
                    available_tokens,
                    source,
                },
                messages: std::mem::take(produced),
            };
        }

        emit(params, seq, RealtimeEvent::TurnStarted { turn }).await;

        let stream = match params
            .provider
            .stream(request, params.credentials.as_ref(), params.cancel.clone())
            .await
        {
            Ok(s) => s,
            Err(ProviderError::Cancelled) => {
                return LoopOutcome::Cancelled { messages: std::mem::take(produced) }
            }
            Err(error) => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(error),
                    messages: std::mem::take(produced),
                }
            }
        };

        let assembled = match consume_stream(params, seq, stream).await {
            StreamOutcome::Assembled(a) => a,
            StreamOutcome::Cancelled => {
                return LoopOutcome::Cancelled { messages: std::mem::take(produced) }
            }
            StreamOutcome::Failed(error) => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(error),
                    messages: std::mem::take(produced),
                }
            }
        };

        let assistant = match assembled {
            Assembled::Complete { blocks, finish_reason, .. } => {
                Message::Assistant { blocks, finish_reason, truncated: false }
            }
            Assembled::Truncated { blocks, .. } => {
                Message::Assistant { blocks, finish_reason: FinishReason::Length, truncated: true }
            }
            Assembled::Invalid { error } => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(ProviderError::Protocol(format!("{error:?}"))),
                    messages: std::mem::take(produced),
                }
            }
        };

        let finish_reason = match &assistant {
            Message::Assistant { finish_reason, .. } => *finish_reason,
            _ => unreachable!(),
        };
        let calls = assistant.tool_calls();
        let assistant_blocks = match &assistant {
            Message::Assistant { blocks, .. } => blocks.clone(),
            _ => unreachable!(),
        };

        produced.push(assistant);
        emit(params, seq, RealtimeEvent::TurnCompleted { finish_reason }).await;

        if calls.is_empty() {
            return LoopOutcome::Completed { messages: std::mem::take(produced) };
        }

        let turn_id = TurnId::generate();
        let mut results: Vec<ToolResultPayload> = Vec::with_capacity(calls.len());
        for (call_id, name, arguments) in calls {
            if params.cancel.is_cancelled() {
                results.push(ToolResultPayload {
                    call_id,
                    is_error: true,
                    text: CANCELLED_BEFORE_START_TEXT.into(),
                });
                continue;
            }
            let result = execute_tool(params, seq, &turn_id, call_id, &name, arguments).await;
            results.push(result);
        }

        produced.push(Message::ToolResult { results: results.clone() });
        chain.push(ModelMessage::Assistant { blocks: assistant_blocks });
        chain.push(ModelMessage::ToolResults { results });

        if params.cancel.is_cancelled() {
            return LoopOutcome::Cancelled { messages: std::mem::take(produced) };
        }
    }
}

enum StreamOutcome {
    Assembled(Assembled),
    Cancelled,
    Failed(ProviderError),
}

async fn consume_stream(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    mut stream: crate::provider::ProviderStream,
) -> StreamOutcome {
    let mut assembler = ResponseAssembler::new();
    loop {
        let item = tokio::select! {
            _ = params.cancel.cancelled() => return StreamOutcome::Cancelled,
            item = stream.next() => item,
        };
        match item {
            None => {
                return match assembler.finalize() {
                    Assembled::Invalid { error: crate::assembler::AssemblyError::EndedWithoutCompletion } => {
                        StreamOutcome::Failed(ProviderError::Protocol(
                            "stream ended without ResponseCompleted".into(),
                        ))
                    }
                    assembled => StreamOutcome::Assembled(assembled),
                };
            }
            Some(Ok(event)) => {
                if let Some(realtime) = to_realtime(&event) {
                    emit(params, seq, realtime).await;
                }
                if let Err(error) = assembler.push(event) {
                    return StreamOutcome::Failed(ProviderError::Protocol(format!("{error:?}")));
                }
            }
            Some(Err(error)) => match error {
                ProviderError::Cancelled => return StreamOutcome::Cancelled,
                other => return StreamOutcome::Failed(other),
            },
        }
    }
}

fn to_realtime(event: &ProviderEvent) -> Option<RealtimeEvent> {
    match event {
        ProviderEvent::TextDelta { block, text } => {
            Some(RealtimeEvent::TextDelta { block: *block, text: text.clone() })
        }
        ProviderEvent::ReasoningDelta { block, text } => {
            Some(RealtimeEvent::ReasoningDelta { block: *block, text: text.clone() })
        }
        ProviderEvent::ToolCallStarted { block, id, name } => Some(RealtimeEvent::ToolCallStarted {
            block: *block,
            id: crate::ids::ToolCallId::from(id.clone()),
            name: name.clone(),
        }),
        ProviderEvent::UsageUpdated(usage) => Some(RealtimeEvent::UsageUpdated { usage: *usage }),
        _ => None,
    }
}

async fn execute_tool(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    turn_id: &TurnId,
    call_id: crate::ids::ToolCallId,
    name: &str,
    arguments: serde_json::Value,
) -> ToolResultPayload {
    let Some(tool) = params.tools.iter().find(|t| t.spec().name == name) else {
        return ToolResultPayload {
            call_id,
            is_error: true,
            text: format!("unknown tool: {name}"),
        };
    };

    let context = ToolContext {
        session_id: params.session_id.clone(),
        run_id: params.run_id.clone(),
        turn_id: turn_id.clone(),
        call_id: call_id.clone(),
    };

    let prepared = match tool.prepare(arguments, &context).await {
        Ok(prepared) => prepared,
        Err(error) => {
            return ToolResultPayload {
                call_id,
                is_error: true,
                text: format!("prepare failed: {error}"),
            }
        }
    };

    let (progress_tx, mut progress_rx) = mpsc::channel::<ToolProgress>(16);
    let exec = ToolExecutionContext {
        cancel: params.cancel.clone(),
        progress: progress_tx,
    };
    let tool = tool.clone();
    let join = tokio::spawn(async move { tool.execute(prepared, exec).await });

    let session_id = params.session_id.clone();
    let branch_id = params.branch_id.clone();
    let run_id = params.run_id.clone();
    let events = params.events.clone();
    let drainer_seq = seq.clone();
    let drainer_call_id = call_id.clone();
    let drainer = tokio::spawn(async move {
        while let Some(progress) = progress_rx.recv().await {
            let run_seq = drainer_seq.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = events
                .send(EventEnvelope {
                    session_id: session_id.clone(),
                    branch_id: branch_id.clone(),
                    run_id: Some(run_id.clone()),
                    revision: 0,
                    run_seq: Some(run_seq),
                    payload: RealtimeEvent::ToolProgress {
                        call_id: drainer_call_id.clone(),
                        message: progress.message,
                    },
                })
                .await;
        }
    });

    let result = join.await;
    let _ = drainer.await;
    match result {
        Ok(Ok(output)) => ToolResultPayload {
            call_id,
            is_error: output.is_error,
            text: output.text,
        },
        Ok(Err(error)) => ToolResultPayload {
            call_id,
            is_error: true,
            text: format!("tool error: {error}"),
        },
        Err(join_error) => ToolResultPayload {
            call_id,
            is_error: true,
            text: format!("tool task failed: {join_error}"),
        },
    }
}

async fn emit(params: &LoopParams, seq: &Arc<AtomicU64>, payload: RealtimeEvent) {
    let run_seq = seq.fetch_add(1, Ordering::SeqCst) + 1;
    let _ = params
        .events
        .send(EventEnvelope {
            session_id: params.session_id.clone(),
            branch_id: params.branch_id.clone(),
            run_id: Some(params.run_id.clone()),
            revision: 0,
            run_seq: Some(run_seq),
            payload,
        })
        .await;
}

async fn finish(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    outcome: LoopOutcome,
) -> LoopOutcome {
    let terminal = match &outcome {
        LoopOutcome::Completed { .. } => RealtimeEvent::RunCompleted,
        LoopOutcome::Failed { reason, .. } => RealtimeEvent::RunFailed { reason: reason.clone() },
        LoopOutcome::Cancelled { .. } => RealtimeEvent::RunCancelled,
    };
    emit(params, seq, terminal).await;
    outcome
}
```

说明:
- `revision: 0` 是占位——真实 Revision 由里程碑四的 Session Actor 在持久化事务后分配(本里程碑无 Store)。
- 工具批次为顺序执行(SPEC §16 阶段 5 才引入 ParallelSafe 并发调度)。

- [ ] **Step 4: 运行全部测试确认通过**

Run: `cargo test -p kaynine-core`
Expected: 全部通过(单元 + `agent_loop` 集成测试,含 cancel 两个用例)。

- [ ] **Step 5: Commit**

```bash
git add crates/kaynine-core/src/agent_loop.rs crates/kaynine-core/tests/agent_loop.rs
git commit -m "feat(core): provider-agnostic agent loop"
```

---

### Task 13: 里程碑验证

**Files:**
- 无新文件;必要时修复。

- [ ] **Step 1: 格式化**

Run: `cargo fmt --all`
Expected: 无输出(成功)。

- [ ] **Step 2: Clippy 零警告**

Run: `cargo clippy --workspace --all-targets -- -D warnings`
Expected: 成功。若有警告,修复后重跑(测试文件中未使用的 `use` 删除)。

- [ ] **Step 3: 全量测试**

Run: `cargo test --workspace`
Expected: 全部通过。

- [ ] **Step 4: 提交修复(如有)并提交里程碑**

```bash
git add -A
git commit -m "chore: milestone 1 verification"
```

- [ ] **Step 5: 对照规格自查**

逐条确认(不写代码,只检查):
- SPEC §4.4:ContentBlock 四变体与 `truncated` 规则 → message.rs/assembler.rs ✔
- SPEC §5.4:悬空 Tool Call 校验 → chain.rs + agent_loop 入口 ✔
- SPEC §6.1:ModelProvider/TokenCounter 签名(含 credentials/cancel)✔
- SPEC §6.4:ProviderEvent 七变体 + ResponseAssembler 职责 ✔
- SPEC §10:TokenMeasurement/Source + 预算公式 ✔
- SPEC §13:KaynineError/RunFailureReason 完整变体 ✔
- SPEC §14.1:乱序、不完整块、参数失败、终态唯一、语义输出后禁重试 → assembler/chain/agent_loop 测试 ✔

---

## 已知留给后续里程碑的事项

- ParallelSafe 并发批次调度 → 里程碑五(SPEC §8.4)
- Policy/Approval/Steer 注入 → 里程碑五
- SQLite/Revision/持久化/恢复事务 → 里程碑三
- Session Actor/真实 Revision 分配/订阅 → 里程碑四
- 真实 Provider(OpenAI/Anthropic)与降级计数链 → 里程碑五之后
- PromptLayer/ContextProvider/Skill → 里程碑六
- 压缩与 CompactionModelSelector → 里程碑七
- 审计报告 4 个残留项(跨进程时钟、取消等待上限、RunNotActive 错误变体、能力解析兜底)→ 对应里程碑的待定项
