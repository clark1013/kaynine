# 里程碑二:SQLite Store 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付 `kaynine-store` 的 SQLite 实现:权威事件日志、事务内投影、Revision 乐观并发、Writer Lease、命令幂等、Blob 原子提交、Branch Fork、崩溃恢复事务,以及 Store Conformance 测试套件(规格 §11、§14.3、§16 阶段 3)。

**Architecture:** 事件溯源 + 事务内投影:每次状态变更在一个事务中校验 Expected Revision 与 Lease → 追加 `session_events` → 按事件派生投影更新 → 推进 Session Revision → Commit。`kaynine-core` 定义 `SessionStore` 端口与权威事件/记录类型;`kaynine-store::sqlite` 用 rusqlite 实现,连接由专用阻塞线程持有(tokio `spawn_blocking` + `Mutex<Connection>`)。时间源统一为 SQLite `unixepoch()`(解决审计残留项 1 的跨进程时钟问题)。

**Tech Stack:** rusqlite(bundled feature,避免系统 sqlite 依赖)、tokio spawn_blocking、serde_json 存 payload、kaynine-core 领域类型。

**规格对照:** SPEC = docs/superpowers/specs/2026-08-24-kaynine-agent-framework-design.md §5.1、§11、§14.3。上一里程碑残留跟进:本里程碑在 SessionStore trait 上补 `revision` 占位文档说明;`execute_tool` 取消阻塞问题留里程碑四。

**执行方式:** 三个批次,每批次一个实现子代理 + 一个合并评审(规格+质量)。批次内任务按 TDD 提交。

---

## 文件结构

```text
crates/kaynine-core/src/
├─ store.rs            新增:AuthoritativeEvent、EntryRecord、SessionRecord、BranchRecord、
│                      RunRecord、ToolCallRecord、SummaryRecord、SteerRecord、ApprovalRecord、
│                      RecoveryReport、SessionStore trait、命令幂等类型
└─ lib.rs              增加 pub mod store;
crates/kaynine-store/
├─ Cargo.toml          依赖 rusqlite(bundled)、tokio、serde_json、kaynine-core、async-trait、thiserror
└─ src/
   ├─ lib.rs           pub mod sqlite;
   └─ sqlite/
      ├─ mod.rs        SqliteStore(公开类型,spawn_blocking 封装)
      ├─ schema.rs     Migration DDL(user_version 递增)
      ├─ connection.rs 内部同步核心:持有 Connection,全部同步方法
      ├─ append.rs     append_events 事务 + 投影派生
      ├─ lease.rs      Writer Lease
      ├─ recovery.rs   恢复事务
      └─ tests.rs      Store Conformance 测试(#[cfg(test)])
```

---

## Task 1 (批次 A): core 端口与权威事件类型

**Files:** Create `crates/kaynine-core/src/store.rs`;Modify `crates/kaynine-core/src/lib.rs`(加 `pub mod store;`)

**类型契约(全部 derive Clone/Debug/PartialEq/Serialize/Deserialize,枚举用 serde tag "kind"):**

```rust
pub struct EntryRecord {
    pub entry_id: EntryId,
    pub parent_entry_id: Option<EntryId>,
    pub message: Message,
}

pub struct SessionRecord {
    pub session_id: SessionId,
    pub definition_id: String,
    pub definition_version: u32,
    pub default_model: ModelId,
    pub created_at_unix: i64,
    pub updated_at_unix: i64,
    pub current_revision: u64,
    pub metadata: serde_json::Value, // 命名空间化 JSON,产品负责
}

pub struct BranchRecord {
    pub branch_id: BranchId,
    pub session_id: SessionId,
    pub head_entry_id: Option<EntryId>,
    pub needs_compaction: bool,
    pub created_at_unix: i64,
}

pub enum RunState { Running, Completed, Cancelled, Failed, Interrupted }

pub struct RunRecord {
    pub run_id: RunId,
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub state: RunState,
    pub model: ModelId,
    pub reasoning: crate::provider::ReasoningLevel,
    pub failure: Option<crate::error::RunFailureReason>,
    pub started_at_unix: i64,
}

pub enum ToolCallState { Planned, Executing, Succeeded, Failed, InDoubt, CancelledBySystem }

pub struct ToolCallRecord {
    pub call_id: ToolCallId,
    pub run_id: RunId,
    pub turn: u32,
    pub name: String,
    pub arguments: serde_json::Value,
    pub state: ToolCallState,
}

pub struct SteerRecord {
    pub steer_id: String,
    pub session_id: SessionId,
    pub content: String,
    pub state: SteerState, // Queued | Applied { entry_id } | Unapplied
    pub received_at_unix: i64,
}

pub struct SummaryRecord {
    pub summary_id: String,
    pub branch_id: BranchId,
    pub covered_until_entry: EntryId,
    pub text: String,
    pub source_hash: String,
    pub provider: ProviderId,
    pub model: ModelId,
    pub prompt_version: String,
    pub usage: crate::message::Usage,
}

pub enum AuthoritativeEvent {
    UserMessageAccepted { entry: EntryRecord },
    RunStarted { run: RunRecord },
    TurnStarted { run_id: RunId, turn: u32 },
    TurnCompleted { run_id: RunId, turn: u32, finish_reason: crate::message::FinishReason },
    AssistantMessagePersisted { entry: EntryRecord },
    ToolCallPlanned { call: ToolCallRecord },
    PermissionDecided { call_id: ToolCallId, decision: String },
    ApprovalRequested { call_id: ToolCallId, deadline_unix: i64 },
    ApprovalResolved { call_id: ToolCallId, approved: bool },
    ToolResultRecorded { entry: EntryRecord, call_id: ToolCallId, synthesized: bool },
    SteerQueued { steer: SteerRecord },
    SteerApplied { steer_id: String, entry: EntryRecord },
    ModelChanged { model: ModelId, reasoning: crate::provider::ReasoningLevel },
    BranchForked { new_branch: BranchRecord, from_branch_id: BranchId, from_entry_id: Option<EntryId> },
    SummaryCheckpoint { summary: SummaryRecord },
    RunTerminal { run_id: RunId, state: RunState, failure: Option<crate::error::RunFailureReason> },
}

pub struct LeaseOwner { pub owner_id: String, pub generation: u64 }

pub enum AppendOutcome {
    Appended { new_revision: u64 },
    RevisionConflict { current_revision: u64 },
    NotLeaseHolder,
    LeaseExpired,
}

pub struct CommandRecord {
    pub command_id: String,
    pub kind: String,
    pub request_hash: String,
    pub result: Option<serde_json::Value>,
}

pub enum CommandOutcome { Accepted, Duplicate(CommandRecord), Conflict }

pub struct CreateSessionRequest {
    pub command: Option<CommandRecord>,
    pub session_id: SessionId,
    pub definition_id: String,
    pub definition_version: u32,
    pub default_model: ModelId,
    pub metadata: serde_json::Value,
}

pub struct ForkRequest {
    pub command: Option<CommandRecord>,
    pub session_id: SessionId,
    pub from_branch_id: BranchId,
    pub from_entry_id: EntryId,
    pub new_branch_id: BranchId,
    pub expected_revision: u64,
    pub owner: LeaseOwner,
}

pub enum ForkOutcome {
    Forked { branch: BranchRecord, new_revision: u64 },
    RevisionConflict { current_revision: u64 },
    NotLeaseHolder,
    NotAncestorOfHead,
    SessionBusy, // 存在活动 Run
}

pub struct RecoveryReport {
    pub session_id: SessionId,
    pub new_revision: u64,
    pub interrupted_runs: Vec<RunId>,
    pub expired_approvals: Vec<ToolCallId>,
    pub in_doubt_calls: Vec<ToolCallId>,
    pub cancelled_calls: Vec<ToolCallId>,
    pub synthesized_results: Vec<ToolCallId>,
    pub unapplied_steers: Vec<String>,
}

#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn migrate(&self) -> Result<(), KaynineError>;
    async fn create_session(&self, request: CreateSessionRequest) -> Result<SessionRecord, KaynineError>;
    async fn list_sessions(&self) -> Result<Vec<SessionRecord>, KaynineError>;
    async fn get_session(&self, session_id: &SessionId) -> Result<Option<SessionRecord>, KaynineError>;
    async fn list_branches(&self, session_id: &SessionId) -> Result<Vec<BranchRecord>, KaynineError>;
    async fn load_chain(&self, head_entry_id: &EntryId) -> Result<Vec<EntryRecord>, KaynineError>; // root→head
    async fn list_tool_calls(&self, run_id: &RunId) -> Result<Vec<ToolCallRecord>, KaynineError>;
    async fn list_steers(&self, session_id: &SessionId) -> Result<Vec<SteerRecord>, KaynineError>;
    async fn append_events(&self, session_id: &SessionId, expected_revision: u64, owner: &LeaseOwner, events: Vec<AuthoritativeEvent>, blobs: Vec<(BinaryRef, Vec<u8>)>) -> Result<AppendOutcome, KaynineError>;
    async fn fork_branch(&self, request: ForkRequest) -> Result<ForkOutcome, KaynineError>;
    async fn record_command(&self, command: CommandRecord) -> Result<CommandOutcome, KaynineError>;
    async fn acquire_lease(&self, session_id: &SessionId, owner_id: &str, ttl_secs: i64) -> Result<LeaseOwner, KaynineError>;
    async fn renew_lease(&self, session_id: &SessionId, owner: &LeaseOwner, ttl_secs: i64) -> Result<bool, KaynineError>;
    async fn release_lease(&self, session_id: &SessionId, owner: &LeaseOwner) -> Result<(), KaynineError>;
    async fn recover_session(&self, session_id: &SessionId, owner: &LeaseOwner) -> Result<RecoveryReport, KaynineError>;
}
```

**测试(最少):** AuthoritativeEvent 每个变体 serde roundtrip;EntryRecord/RunRecord roundtrip。约 3 个测试函数(用循环覆盖变体)。

**提交:** `feat(core): session store port and authoritative events`

## Task 2 (批次 B): SQLite schema、migrations、连接层

**Files:** kaynine-store Cargo.toml + src/lib.rs + src/sqlite/{mod.rs,connection.rs,schema.rs}

**DDL(schema.rs,PRAGMA user_version = 1;所有时间戳 INTEGER unixepoch,由 SQLite `unixepoch()` 生成):**

```sql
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
```

**连接层:** `SqliteStore::open(path)` → 打开连接、设置 `PRAGMA journal_mode=WAL; foreign_keys=ON; busy_timeout=5000`、运行 migrations;内部 `Arc<Mutex<Connection>>`;每个 trait 方法体 `tokio::task::spawn_blocking` 包同步实现。`migrate()` 幂等(比较 user_version)。

**测试:** 打开临时文件 DB(每测试 `tempfile` 或 `std::env::temp_dir` + uuid 文件名,测试后删除):user_version=1;重复 migrate 幂等;WAL 生效。3 个测试。

**提交:** `feat(store): sqlite schema, migrations, connection layer`

## Task 3 (批次 B): append_events 事务与投影

**Files:** src/sqlite/append.rs(+mod.rs 接线)

**算法(单事务,全部同步):**
1. `BEGIN IMMEDIATE`
2. 读 sessions.current_revision;≠ expected → 返回 `AppendOutcome::RevisionConflict { current_revision }`(回滚)
3. 读 writer_leases:无记录/owner_id 或 generation 不匹配 → `NotLeaseHolder`;`expires_at_unix < unixepoch()` → `LeaseExpired`(均回滚)
4. blobs:逐个 `INSERT OR IGNORE`(hash 去重;首引用 Entry 与 Blob 同事务,由调用方保证同批)
5. 对每个 event 依次:revision = prev+1 写入 session_events;按变体更新投影:
   - UserMessageAccepted/AssistantMessagePersisted/ToolResultRecorded/SteerApplied → INSERT entries;ToolResultRecorded 额外 UPDATE tool_calls.state(按 entry 内 is_error → Failed/Succeeded;synthesized=true 且非 error → Succeeded)
   - RunStarted → INSERT runs(state=Running);RunTerminal → UPDATE runs.state + failure
   - TurnStarted/TurnCompleted → 无独立表(turn 属于 run 投影,先落 session_events 即可;runs 不变)
   - ToolCallPlanned → INSERT tool_calls(state=Planned)
   - ApprovalRequested → INSERT approval_records(state='waiting', deadline);ApprovalResolved → UPDATE state='resolved'/'denied'
   - SteerQueued → INSERT queued_inputs(state='Queued');SteerApplied → UPDATE state='Applied'(payload 记录 entry_id)
   - BranchForked → INSERT branches(new_branch, head=from_entry_id, needs_compaction=1 当 from_entry 不是现有 Head 祖先链上的摘要覆盖点——简化:fork 专用路径处理,见 Task 4;append 路径仅 INSERT)
   - SummaryCheckpoint → INSERT summaries;并把 branch.needs_compaction 置 0
   - ModelChanged → UPDATE sessions.default_model(+updated_at)
   - PermissionDecided → 无投影(仅事件审计)
6. UPDATE sessions SET current_revision=最后 revision, updated_at=unixepoch()
7. COMMIT → `Appended { new_revision }`

**投影派生要求:** entries.payload 存 EntryRecord JSON;runs/tool_calls 等行字段由记录字段展开;state 枚举序列化为变体名字符串。

**测试:** 追加多事件得到连续 revision;expected 不匹配 → RevisionConflict;错误 owner → NotLeaseHolder;过期 lease → LeaseExpired;UserMessageAccepted 后 entries 可读;RunStarted→ToolCallPlanned→ToolResultRecorded 后 tool_calls.state=Failed(is_error);同事务多事件原子(中途构造非法事件如引用不存在 run → 整体回滚,current_revision 不变)。≥6 个测试。

**提交:** `feat(store): append_events with transactional projections`

## Task 4 (批次 B): 命令幂等、Blob、Fork

**Files:** append.rs 扩展或新 idempotency.rs / fork 逻辑

**record_command:** INSERT,主键冲突 → 读回:kind/request_hash 相同且 result 非空 → `Duplicate`;kind 或 hash 不同 → `Conflict`。命令先落库 result 为 NULL;调用方成功后 UPDATE result(提供 `complete_command(command_id, result)`)——为收敛,M2 提供 `record_command`(Accepted/Duplicate/Conflict)与 `complete_command(command_id, result_json)`。

**Blob 测试:** 同一 hash 两次插入不重复;`load_blob(sha256)` 读回字节。1-2 个测试 + trait 增补 `load_blob`。

**fork_branch 事务算法:**
1. BEGIN IMMEDIATE;校验 lease + expected revision(同 append)
2. 校验 session 存在;`runs WHERE session_id AND state='Running'` 存在 → `SessionBusy`
3. 从 from_branch.head 沿 entries.parent_entry_id 回溯到根,收集路径 EntryId 集合;from_entry_id 不在集合 → `NotAncestorOfHead`
4. 写 BranchForked 事件(new_branch.head=from_entry_id,needs_compaction=1 若该 branch 原有 summary 且 from_entry 不在 summary.covered_until 覆盖路径内——简化:存在 summaries WHERE branch_id=from_branch 且 covered_until 不在 from_entry 的祖先集合内 → needs_compaction=1,否则 0)
5. 投影 INSERT branches;revision+1;COMMIT → Forked

**测试:** fork 到中间 entry 成功且 head 正确;fork 到非祖先 entry → NotAncestorOfHead;活动 Run → SessionBusy;revision 冲突;fork 不产生模型调用(无 provider——纯 SQL 断言,只验证事务内无外部调用可能)。≥4 测试。

**提交:** `feat(store): command idempotency, blobs, branch fork`

## Task 5 (批次 C): Writer Lease

**Files:** src/sqlite/lease.rs

**算法:**
- acquire:BEGIN IMMEDIATE;无行 → INSERT(owner, generation=1, expires=now+ttl)→ LeaseOwner{generation:1};有行且未过期 → Err `KaynineError::SessionBusy`;有行且已过期 → generation+1、owner 替换、续期 → LeaseOwner{generation: 旧+1}
- renew:owner_id+generation 匹配且未过期 → 延长;否则 false
- release:匹配则 DELETE;不匹配无操作
- 时间全部用 SQLite `unixepoch()`(同一 DB 时钟,规避跨进程时钟漂移)

**测试:** 首次 acquire;持有期内他人 acquire → SessionBusy;过期后他人接管 generation 递增;原 owner 旧 generation renew 失败;release 后可重新 acquire。≥5 测试。

**提交:** `feat(store): writer leases with generation takeover`

## Task 6 (批次 C): 恢复事务

**Files:** src/sqlite/recovery.rs

**算法(单事务,先校验 lease):** 对该 session:
1. runs state='Running' → 'Interrupted' + RunTerminal{Interrupted} 事件
2. approval_records state='waiting' → 'expired' + 为对应 tool_call 写合成 ToolResultRecorded entry(is_error=true,text="审批已过期",按原 Tool Call 顺序)
3. tool_calls state='Executing'(无结果 entry)→ 'InDoubt' + 合成 entry(text="工具可能已经执行,但未记录到结果,不得假定可以安全重试");state='Planned' → 'CancelledBySystem' + 合成 entry("工具在执行前被取消")
4. queued_inputs state='Queued' → 'Unapplied'
5. 幂等:tool_call 已有对应 ToolResultRecorded entry(查 entries payload 中 call_id)则跳过,不再生成第二个结果
6. 全部新事件按 revision 追加,COMMIT → RecoveryReport

**测试(§14.3):** 崩溃现场(Running run + planned tool_call + executing tool_call + waiting approval + queued steer)恢复后:run Interrupted、approval expired、planned→CancelledBySystem、executing→InDoubt、steer Unapplied;合成 ToolResult entry 存在且顺序=原调用顺序;恢复幂等(再跑一次 → new_revision 不变/无新合成 entry);恢复事务后 load_chain 通过 chain::project_and_validate 校验(悬空已闭合)。≥4 测试。

**提交:** `feat(store): crash recovery transaction`

## Task 7 (批次 C): Conformance 套件与验证

**Files:** src/sqlite/tests.rs 整合 + 里程碑验证

**Conformance 覆盖(§14.3):** Append 连续 revision、Fork、Revision Conflict、Lease、Migration、Blob 原子(引用 Entry 与 Blob 同事务:构造带 BinaryRef 的 User Message append + blob 同批 → load_blob 成功)、Event Log 与 Projection 一致性(重放 session_events 重建的 entries 集合 = entries 表)、command_id 幂等 + 冲突、Steer queued→applied、崩溃恢复一致性。大部分已在前序任务,此处补:事件/投影一致性测试、blob 原子测试、steer 状态转换测试。

**验证步骤:** `cargo fmt --all`;`cargo clippy --workspace --all-targets -- -D warnings`;`cargo test --workspace` 全绿;对照 SPEC §11 约束逐条自查(WAL/FK/Busy Timeout ✓、Migration 递增 ✓、command_id ✓、Lease Generation ✓、Blob 去重 ✓、恢复规则 ✓)。

**提交:** `test(store): conformance suite` + `chore: milestone 2 verification`

---

## 已知简化(显式记录,非规格违反)

- turns 表:SPEC 列出 `turns` 投影表,但 Turn 数据完全含于事件流;v0.1 以 runs+tool_calls+entries 重建 Turn,M2 不建独立 turns 表(记录为 M3 如需再加——若 M3 Runtime 需要 turn 查询再补 migration)。
- SessionRecord.metadata 为原样 JSON;命名空间校验留给产品层。
- load_chain 全量加载链,压缩后上下文裁剪在 M7 处理。
