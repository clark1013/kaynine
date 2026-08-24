# 里程碑三:Runtime 与 Session Actor 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付 `kaynine-runtime`:AgentService/AgentRuntime 门面、每 Session 一个 Actor 的单写者模型、真实 Revision 分配、start_run 全流程(User Message + run_started 落库后返回)、运行中权威事件持久化与广播、Snapshot 优先订阅与 ResyncRequired、cancel/update_session/fork_branch 透传、release_session 与 shutdown(规格 §12、§16 阶段 4)。

**Architecture:** core 的 Agent Loop 增加 `RunHooks` 端口:loop 在每个持久化点(assistant 落库、tool call 计划、tool result 落库、turn 起止)await 钩子,保证"先落库再执行"不变量(§5.4)。runtime 的 SessionActor 持有 Writer Lease,维护内存 current_revision,钩子实现把权威事件经 append_events 提交后向 broadcast 通道广播(带真实 revision);实时 Delta 直接转发(带最近已提交 revision)。订阅第一项是原子 Snapshot,消费过慢返回 ResyncRequired + 新 Snapshot。

**Tech Stack:** tokio mpsc/broadcast/oneshot、kaynine-core(loop/store/chian 端口)、kaynine-store(测试用 SqliteStore)。runtime 不依赖具体 store 实现(通过 `Arc<dyn SessionStore>`)。

**规格对照:** SPEC §3.2、§5.3、§12。上一里程碑残留跟进:本里程碑在 RunHooks/loop 层处理"工具不响应取消"问题(取消等待上限)。

**执行方式:** 三个批次,每批次实现子代理 + 合并评审。

---

## Task 1 (批次 A): core RunHooks 端口与 loop 集成

**Files:** Modify `crates/kaynine-core/src/agent_loop.rs`、`store.rs`

**契约:**

```rust
// agent_loop.rs
#[async_trait]
pub trait RunHooks: Send + Sync {
    async fn on_turn_started(&self, turn: u32) -> Result<(), RunFailureReason>;
    async fn on_assistant_message(&self, message: &Message) -> Result<(), RunFailureReason>;
    async fn on_tool_calls_planned(&self, calls: &[(ToolCallId, String, serde_json::Value)]) -> Result<(), RunFailureReason>;
    async fn on_tool_results(&self, results: &[ToolResultPayload]) -> Result<(), RunFailureReason>;
    async fn on_turn_completed(&self, turn: u32, finish_reason: FinishReason) -> Result<(), RunFailureReason>;
}

pub struct NoopHooks;
// 实现全部方法返回 Ok(())

// LoopParams 增加:
pub hooks: Arc<dyn RunHooks>,
```

**Loop 集成点(保证 §5.4 顺序):**
- TurnStarted 事件发出前:on_turn_started
- assistant 消息构造后、produced.push 前:on_assistant_message;钩子 Err → Run 以该 Failed 原因结束(消息不进入 produced)
- 工具批次开始前(逐调用执行前,整批一次):on_tool_calls_planned(calls 按原顺序);Err → 不执行任何工具,Run Failed
- 每个工具结果产生后立即?——为减少事务数:整批结束后 on_tool_results(&results)(批次粒度);Err → Run Failed(结果仍进 produced?否——Err 时 Run Failed 且 ToolResult 消息不追加,恢复事务会兜底)
- TurnCompleted 事件发出前:on_turn_completed
- 取消等待上限(残留跟进):execute_tool 中 join.await 包 `tokio::time::timeout(hard: cancel 后 30s, join)`——超时则结果置为 in_doubt 文案 payload("工具可能已经执行,但未记录到结果,不得假定可以安全重试"),LoopParams 增加 `cancel_grace: Duration`(默认 30s)

**测试:** RecordingHooks(记录调用序列)断言顺序:on_turn_started → on_assistant_message → on_tool_calls_planned → on_tool_results → on_turn_completed;on_tool_calls_planned 返回 Err 时 FakeTool 不被执行且 Run Failed;on_assistant_message Err 时 Run Failed 且 produced 为空;NoopHooks 全路径通过。≥4 测试。

**store.rs 增加:** `AuthoritativeEvent::SessionMetadataUpdated { metadata: serde_json::Value }`(投影:UPDATE sessions.metadata)+ roundtrip 测试。

**提交:** `feat(core): run hooks for mid-run persistence`

## Task 2 (批次 B): Runtime 类型与 Actor 生命周期

**Files:** kaynine-runtime(Cargo.toml 依赖 core/store/store-sqlite?否——store 仅 trait,SqliteStore 由宿主传入;dev-dependencies kaynine-store)

**公开类型(全部 Serde):**

```rust
pub struct AgentRuntime { store, actors: Mutex<HashMap<SessionId, ActorHandle>>, shutting_down: AtomicBool }
impl AgentRuntime {
    pub fn new(store: Arc<dyn SessionStore>) -> Self
    pub async fn create_session(&self, req) -> Result<SessionRecord, KaynineError>       // 直接走 store + command
    pub async fn list_sessions(&self) -> Result<Vec<SessionRecord>, KaynineError>
    pub async fn get_snapshot(&self, session_id) -> Result<SessionSnapshot, KaynineError> // 空闲直接查 store;活动则向 actor 请求
    pub async fn list_branches(&self, session_id) -> Result<Vec<BranchRecord>, KaynineError>
    pub async fn fork_branch(&self, req: ForkRequest) -> Result<ForkOutcome, KaynineError> // 活动Run检查经actor,事务在store
    pub async fn update_session(&self, req: UpdateSessionRequest) -> Result<SessionRecord, KaynineError>
    pub async fn start_run(&self, req: StartRunRequest) -> Result<RunAccepted, KaynineError>
    pub async fn cancel(&self, req: CancelRequest) -> Result<CancelOutcome, KaynineError>
    pub async fn watch_session(&self, session_id) -> Result<SessionSubscription, KaynineError>
    pub async fn release_session(&self, session_id) -> Result<ReleaseOutcome, KaynineError>
    pub async fn shutdown(&self, grace: Duration) -> Result<ShutdownReport, KaynineError>
}

pub struct StartRunRequest { command_id, session_id, branch_id, content: Vec<ContentBlock>, model_override: Option<ModelId>, reasoning_override: Option<ReasoningLevel>, provider: Arc<dyn ModelProvider>, token_counter: Arc<dyn TokenCounter>, credentials: Arc<dyn CredentialProvider>, tools: Vec<Arc<dyn Tool>>, capabilities: Option<ModelCapabilities>, system_prompt: String, budget: BudgetPolicy, max_turns: Option<u32> }
pub struct RunAccepted { run_id, user_entry_id, revision }
pub struct CancelRequest { command_id, session_id, run_id }
pub enum CancelOutcome { Cancelled { revision }, AlreadyTerminal { state: RunState } }
pub struct UpdateSessionRequest { command_id: Option<String>, session_id, default_model: Option<ModelId>, reasoning: Option<ReasoningLevel>, metadata: Option<Value> }
pub struct SessionSnapshot { session, branches, chains: HashMap<BranchId, Vec<EntryRecord>>, active_run: Option<ActiveRunInfo>, current_revision: u64, last_run_seq: Option<u64>, unapplied_steers: Vec<SteerRecord> }
pub struct ActiveRunInfo { run_id, branch_id, model }
pub enum SubscriptionItem { Snapshot(Box<SessionSnapshot>), Event(EventEnvelope<RealtimeEvent>), ResyncRequired }
pub struct SessionSubscription { /* 内部 */ pub async fn next(&mut self) -> Option<SubscriptionItem> }
pub struct ShutdownReport { cancelled_runs: Vec<RunId>, interrupted_runs: Vec<RunId>, released_sessions: usize }
pub enum ReleaseOutcome { Released, RunAlreadyActive, NotFound }
```

**SessionActor:** tokio task + mpsc<ActorCommand>(StartRun/Cancel/Watch/SubSnapshot/UpdateSession/Release/ShutdownNotify);启动时 acquire_lease(owner_id = format!("actor-{uuid}"), ttl 60s;被持有 → Err(SessionBusy)),后台续租任务(ttl/2 间隔),首次成功后立即 recover_session(拿回真实 current_revision,广播恢复事件省略——Snapshot 提供)。Actor 内存态:current_revision、active_run: Option<ActiveRun{run_id, cancel: CancellationToken, join: JoinHandle}>,broadcast::Sender<EventEnvelope<Realtime>>(capacity 256)。

**提交:** `feat(runtime): agent runtime facade and session actor lifecycle`

## Task 3 (批次 B): start_run 全流程与事件桥

**算法(actor 内):**
1. active_run.is_some() → Err(RunAlreadyActive); shutting_down → Err(InvalidRequest)
2. 命令幂等(同 fork 模式,原子:result = RunAccepted payload)
3. 一次 append_events:UserMessageAccepted(entry: parent=branch head, branch_id, Message::User{content}) + RunStarted(RunRecord{Running, model=override.unwrap_or(session.default_model), reasoning=...}) → Appended{rev};失败映射(RevisionConflict→重读后 Err(RevisionConflict))
4. 返回 RunAccepted;spawn run task:
   - load_chain(head=user entry) → Vec<Message>
   - RunHooksImpl{actor refs}:每个钩子构造对应 AuthoritativeEvent(assistant→AssistantMessagePersisted(entry, parent=当前链尾,branch)、tool_calls_planned→ToolCallPlanned×n(Executing 初始态 Planned)、tool_results→ToolResultRecorded×n(entry 链尾,按批次一条 ToolResult 消息含全部结果)+ tool_calls state 更新投影已处理)、on_turn_* → TurnStarted/TurnCompleted;append_events(expected=内存 revision)→ 更新 revision → 把已提交权威事件逐条以 EventEnvelope{revision=各自 revision, run_seq=递增}广播;同时把 loop 的 realtime events(经 LoopParams.events 通道)以当前 revision 转发广播(run_seq 由 loop 分配,权威与实时共享 run_seq 计数——hooks 广播的 run_seq 由 RunHooksImpl 自己维护计数器,与 loop 的计数独立但保证权威事件单调递增)
   - LoopParams.events = mpsc → run task 内 select 转发到 broadcast
   - loop 结束:RunTerminal{state=failure→Failed(reason)/Cancelled/Completed} append + 广播;join 完成 → actor.active_run=None
   - append 失败(RevisionConflict 等)→ cancel loop,RunTerminal{Failed(Internal)}
5. Actor 命令处理期间 run task 不阻塞 actor(独立 task;hooks 经 actor 弱引用回写 revision——用 Arc<Mutex<u64>> + append 时带 lease owner;lease 由 actor 共享 Arc)

**测试:** FakeProvider 文本单轮:create→start_run→watch 收到 Snapshot→RunStarted(带真实 revision≥1)→TurnStarted→TextDelta→TurnCompleted→RunCompleted;get_snapshot:entries 含 user+assistant,session.current_revision=事件数;两轮工具流:store 中 tool_calls Planned→Succeeded 投影正确;RunAlreadyActive;RevisionConflict 不会发生(单写者)。取消流:cancel → RunCancelled 权威事件 + run 状态 Cancelled + 合成结果已持久化(若批次中)。≥6 集成测试(用 SqliteStore temp db)。

**提交:** `feat(runtime): start_run with authoritative persistence bridge`

## Task 4 (批次 C): 订阅、快照、shutdown、验证

- watch_session:向 actor 请求(Snapshot 构建:store 查询 + actor active_run/last_run_seq),订阅者注册 broadcast receiver,next():Lagged → ResyncRequired → 自动重取 Snapshot;Snapshot 第一项原子(先拿 receiver 再取 snapshot,中间事件靠后续 broadcast 重放?简化:先取 snapshot 后注册 receiver 可能丢事件——顺序:注册 receiver→取 snapshot→返回;重叠事件可能重复,宿主按 revision/run_seq 去重——文档注明)
- update_session:无活动 Run(有 → Err(SessionBusy));一次 append_events(ModelChanged/SessionMetadataUpdated)
- release_session:活动 Run → RunAlreadyActive;否则停止续租、release_lease、actor 退出、registry 移除
- shutdown:置 shutting_down;对所有 actor:取消活动 run、等待 grace 内 join;超时 RunTerminal Interrupted + 报告;release 全部 lease;报告 ShutdownReport
- 慢消费者测试:capacity 256,订阅后不消费、跑 300+ 事件 → next() 得到 ResyncRequired + 新 Snapshot
- 验证:fmt/clippy/全测;SPEC §12 API 面自查;验收标准对照(创建/恢复/Fork 已在 M2,本里程碑 start_run/watch/cancel/shutdown)

**提交:** `feat(runtime): subscriptions, shutdown, release` + `chore: milestone 3 verification`

---

## 已知简化(显式记录)

- 权威事件广播的 run_seq 由 hooks 桥独立分配(保证单调),与 loop 实时 run_seq 不共享序列——宿主按 revision 排权威事件、按 run_seq 排同一 Run 内事件;两者混排的去重规则写入 SessionSubscription 文档(SPEC §5.3 允许该解释)
- capabilities 未提供时用 provider.capabilities() 解析(M6 引入静态目录前的过渡)
- 多进程并发由 store 层 lease/conflict 兜底;actor 内不重试 RevisionConflict(单写者下不应发生,发生即 Internal)
- start_run/update_session 两阶段幂等窗口:`record_command` Accepted 之后、`complete_command` 之前进程崩溃,同 command_id 重放会得到 Internal(结果为空)而非重放执行——宿主需换新 command_id 重试并自行检查状态
- `watch_session` 在 Writer Lease 被其它进程持有时返回 `Err(SessionBusy)`(v0.1 面向单进程桌面;多进程观看可直接读 store,无需 actor)
- ResyncRequired 后的新 Snapshot 为 store-only(不含活动 actor 的 active_run 内存态);首次 Snapshot 经 actor 命令构建,含 active_run/last_run_seq
