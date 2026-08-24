# 里程碑四:Policy、审批、Steer 与并行工具批次 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 落实规格 §8 与 §16 阶段 5:Policy 端口与决策优先级、审批模式(DisabledFailClosed / Interactive 有限超时)、`resolve_approval` API、Steer 队列与安全点注入、ParallelSafe 并行工具批次、权限拒绝作为结构化 Tool Error 继续运行。

**Architecture:** core 新增 `Policy`/`ApprovalHandler`/`SteerSource` 三个端口。loop 在工具执行前经 prepare 得到 Capability 声明,调用 Policy.evaluate → Allow / Deny(结构化错误结果,Run 继续)/ Ask(有 ApprovalHandler 则等待,否则 Fail Closed)。SteerSource 在安全点(工具批次持久化后、无工具响应完成后)排空注入,Run 终止条件变为"无工具调用且无待处理 Steer"(§4.3)。全部 ParallelSafe 的批次并发执行,结果仍按原始调用顺序;任一 Sequential 则整批顺序。runtime 提供 InteractiveApprovalHandler(先持久化 ApprovalRequested+截止时间,再广播等待审批,等待 oneshot 或超时)、steer/resolve_approval API、默认决策链。

**规格对照:** SPEC §8(Policy/审批/并发/取消)、§5.1-§5.2(审批权威/实时事件)、§7(Steer 语义)、§13(权限拒绝行为)。

**执行方式:** 两个批次(核心 loop 集成;runtime API)+ 合并评审。

---

## Task 1 (批次 A): core 端口与 loop 集成

**新端口(agent_loop.rs 或新 policy.rs):**

```rust
pub struct PolicyRequest { pub call: PreparedToolCall, pub session_id: SessionId, pub run_id: RunId, pub turn: u32 }
pub enum Decision { Allow, Deny { reason: String }, Ask }
#[async_trait] pub trait Policy: Send + Sync {
    async fn evaluate(&self, request: PolicyRequest) -> Result<Decision, PolicyError>;
}
pub struct ApprovalRequest { pub call_id: ToolCallId, pub name: String, pub capabilities: Vec<Capability>, pub deadline_unix: i64 }
pub enum ApprovalDecision { Approved, Denied { reason: String } }
#[async_trait] pub trait ApprovalHandler: Send + Sync {
    async fn wait(&self, request: ApprovalRequest, cancel: CancellationToken) -> ApprovalDecision;
}
#[async_trait] pub trait SteerSource: Send + Sync {
    async fn pending(&self) -> Vec<String>;   // 安全点排空:返回并清除(注入内容按到达顺序)
}
```

**LoopParams 增加:** `policy: Arc<dyn Policy>`,`approval: Option<Arc<dyn ApprovalHandler>>`,`steer: Option<Arc<dyn SteerSource>>`;默认提供 `AllowAllPolicy`、`DenyAllPolicy`(testing)。

**Loop 集成:**
- 工具批次中每个调用:prepare 成功后(得到 capabilities)→ policy.evaluate(Ask 且无 handler → Deny{reason:"审批未启用"} Fail Closed;Ask 且有 handler → 构造 ApprovalRequest(deadline = now+timeout,由 handler 自定)await,select cancel;Deny → ToolResultPayload{is_error, text: format!("权限拒绝: {reason}")},不执行;Allow → 执行)
- Policy evaluate 本身纳入 cancel select
- RealtimeEvent 新增:`ApprovalPending { call_id, deadline_unix }`、`ApprovalResolved { call_id, approved: bool }`(handler 通过现有 events 通道?handler 在 runtime 侧,不经 loop events——由 runtime handler 直接广播;loop 无需发)
- **Steer 注入**:无工具调用的 assistant 落库后、RunCompleted 判定前:`if let Some(s) = steer { let items = s.pending().await; if !items.is_empty() { 对每条:chain.push(ModelMessage::User{...}); hooks.on_steer_applied(&items)?; emit SteerInjected? -> 新 RealtimeEvent::SteerInjected { count } ; continue 下一 turn } }`;工具批次持久化后同样检查注入。终止条件:无工具 && 注入后无新 pending(再次 pending() 已空)
- RunHooks 增加 `on_steer_applied(&self, contents: &[String]) -> Result<(), RunFailureReason>`(默认 Ok)
- **并行批次**:批次内所有工具 spec.concurrency == ParallelSafe → `join_all` 并发执行(每个仍走 policy gate;gate 顺序执行避免乱序审批,仅 execute 并发);否则整批顺序。结果按原始调用顺序重排。取消:cancel 后对并发批次整体应用 cancel_grace 超时,未完成者合成 in_doubt 结果。

**测试:** AllowAll 直行;Deny 产生结构化错误且 Run 继续(下一轮文本收尾);Ask+无 handler → Fail Closed 错误结果且继续;Ask+handler 批准/拒绝/超时(测试 handler 模拟);Steer 注入:无工具响应后 pending 有 2 条 → 注入 2 条 User 消息 → 下一轮;工具批次后注入;无 Steer 时立即终止;ParallelSafe 并发(两个 sleepy 工具总耗时 < 串行一半,结果顺序不变);Mixed(一个 Sequential)→ 顺序。≥10 测试。

## Task 2 (批次 B): runtime 审批与 Steer API

- `InteractiveApprovalHandler { store, session/branch/run ids, revision Arc, broadcast, deadline_timeout, pending: Arc<Mutex<HashMap<ToolCallId, oneshot::Sender<bool>>>> }`:wait() → append ApprovalRequested(deadline=now+timeout, DB 时钟;获取 now 经 store?用 host unix + 立即持久化的 deadline 由 store 写入——deadline 由 handler 构造,存入事件;超时比较用 host 时钟与 deadline)→ 广播 ApprovalPending → await oneshot select 超时 → 超时:append ApprovalResolved{approved:false}? 规格语义:超时=拒绝 → ApprovalResolved{approved:false} + 返回 Denied{reason:"审批超时"};批准/拒绝同理持久化 + 广播 ApprovalResolved → 返回。
- `SteerRequest { command_id, session_id, run_id, content }` → `SteerAccepted { steer_id, revision }`:无活动 Run → Err(InvalidRequest)(已记录简化);append SteerQueued;run task 的 SteerSource 实现:pending() 从 actor 的内存队列读(actor 收到 SteerQueued 后入队)——安全点排空时 on_steer_applied 持久化 SteerApplied(entry 链尾,每条一个 User entry)+ 返回内容。
- `resolve_approval(request) -> ApprovalOutcome { Resolved{approved}, Expired, NotFound }`:actor 查 pending map → send oneshot → 已被超时处理 → Expired;未知 call → NotFound。幂等 command_id。
- `DisabledFailClosed`:产品未注入 handler 时 Ask → 拒绝(loop 已有 Fail Closed 语义,runtime 侧无需额外)。
- 决策链 `DefaultPolicy { hard_deny: HashSet<Capability 模式>, grants: Arc<dyn SessionStore> }`:优先级 = 产品硬拒绝(匹配即 Deny)→ policy_grants 持久授权(命中 Allow)→ Session 授权(v0.1:无,占位)→ 产品预授权(闭包)→ 默认(Ask for mutating, Allow for read-only:FileRead/NetworkAccess GET?简化:Product 配置闭包决定,默认 Deny+Ask 由产品)。v0.1 交付组合器 `PolicyChain(Vec<Arc<dyn Policy>>)` 首个非 Allow 决定?——规格优先级语义:实现 `chained_policy!` 顺序:hard_deny → grants → product → default(全部返回 Allow 时 Allow;任一 Deny 即 Deny;否则第一个 Ask)。
- StartRunRequest 增加 `policy`、`approval: Option<Arc<dyn ApprovalHandler>>`(或 runtime 构造 Interactive handler 当 approval_mode=Interactive)。

**测试(runtime 集成,SqliteStore):** Ask 工具(交互 handler)→ watch 收到 ApprovalPending → resolve_approval(true) → 工具执行 → 完成;resolve(false) → 权限拒绝结果继续;超时(handler timeout 200ms)→ 拒绝;steer:活动 Run 中 steer 2 条 → 注入后 Run 继续 → 链上有 2 条 User entry + SteerApplied 状态;无活动 Run steer → InvalidRequest;DisabledFailClosed:Ask 策略无 handler → 拒绝。≥7 测试。

## 验证

fmt/clippy/全测;SPEC §8 逐条自查(决策优先级、Fail Closed、审批持久化先行、并发规则、Steer 语义、取消);§14.4 Policy 测试项覆盖。

---

## 已知简化

- steer 无活动 Run 返回 InvalidRequest(规格错误分类无 RunNotActive 变体,已记录)
- Session 授权层 v0.1 为空占位(无跨 Run 会话级授权 UI)
- 审批 deadline 用宿主时钟构造、超时判定也在宿主侧(跨进程漂移场景由 DB 恢复规则兜底:恢复时全部过期)
- grants 匹配为 Capability 全等(路径/origin 通配留给产品闭包)
