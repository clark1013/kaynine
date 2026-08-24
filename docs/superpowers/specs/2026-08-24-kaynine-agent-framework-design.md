# Kaynine Agent Framework 设计规格

日期：2026-08-24
状态：已确认，等待书面规格复审

## 1. 背景与目标

Kaynine 是一个用 Rust 实现、宿主无关的单 Agent 框架。它借鉴 pi 的模型适配、Agent Loop、工具调用、事件流、会话分支和上下文压缩语义，但不追求源代码级重写或兼容 pi 的 TypeScript API、JSONL 会话、RPC 协议和扩展系统。

首要使用场景是多个 Tauri 桌面产品共享同一套 Agent 能力，但 Tauri 不是框架边界。未来的 CLI 和 Server 应直接复用同一个 Runtime，无需修改核心 Agent、Provider 或 Store 实现。

v0.1 支持 macOS、Windows 和 Linux，完成以下能力：

- OpenAI Responses、Anthropic Messages 和 OpenAI-compatible 模型接入
- 流式模型响应与产品自定义工具调用
- SQLite 会话持久化、恢复、分支和压缩摘要
- 工具权限策略、可选用户审批和完全预授权的自主模式
- 每个会话一个活动 Run，支持取消和运行中 Steer
- 可组合的 Prompt、产品上下文和纯提示词 Skill
- 崩溃后一致恢复及跨平台契约测试

## 2. 已确定的范围

### 2.1 产品定位

- Kaynine 是通用 Agent 内核，不以 Coding Agent 为中心。
- 文件、进程和代码编辑能力属于可选工具包。
- 产品通过 Rust trait 注册自己的工具、Prompt、上下文、凭据和策略。
- 首版只支持单 Agent，不提供父子 Agent、任务委派、DAG 或多 Agent 调度。

### 2.2 宿主边界

Kaynine 不提供 `kaynine-tauri` crate。每个产品自行将宿主命令、事件和生命周期适配到 `AgentService`。

未来宿主关系如下：

```text
Tauri 产品 ── 产品自有 commands/events ─┐
CLI        ── 参数与终端渲染          ├── AgentService
Server     ── HTTP/WS/CBOR 协议       ┘
```

网络协议、认证、限流、断线重连和多客户端同步属于未来 Server 适配层，不进入 v0.1。

### 2.3 明确非目标

v0.1 不实现：

- 多 Agent 与持久化工作流
- Gemini 或 pi 的完整 Provider 列表
- pi API、扩展、会话或 RPC 兼容
- 动态 Rust、JavaScript 或 Shell 插件
- 框架内密钥持久化
- 通用网络协议、Server 或 CLI 产品
- 同一 Session 中的并行 Run
- 流式 Assistant 文本的崩溃恢复
- 进程内安全沙箱

## 3. 总体架构

采用分层 Rust workspace 和每 Session 一个 Actor 的结构：

```text
kaynine/
└─ crates/
   ├─ kaynine-core
   ├─ kaynine-runtime
   ├─ kaynine-providers
   ├─ kaynine-store
   └─ kaynine-tools
```

依赖方向保持单向：

```text
kaynine-runtime   ─┐
kaynine-providers ├── kaynine-core
kaynine-store     ┤
kaynine-tools     ┘

产品应用 ── kaynine-runtime + providers + store + 可选 tools
```

### 3.1 `kaynine-core`

职责：

- ID、消息、内容块、Usage、错误和事件等领域类型
- `ModelProvider`、`Tool`、`Policy`、`CredentialProvider`、`SessionStore`、`PromptLayer` 和 `ContextProvider` 等端口 trait
- Provider 无关的 Agent Loop
- Provider 流事件组装和校验
- 工具参数校验、批次调度和上下文构建
- 上下文预算与压缩决策

限制：

- 不依赖 Tauri、SQLite 或具体模型厂商
- 不保存宿主对象
- 不包含产品 UI 或产品业务状态

### 3.2 `kaynine-runtime`

职责：

- 提供唯一的 `AgentService` 门面及具体 `AgentRuntime`
- 管理 Session Actor、活动 Run、Steer 队列和订阅
- 保证每个 Session 只有一个状态写入者
- 协调 Core、Provider、Store、Policy、Credential 和 Tool
- 先持久化权威状态，再向宿主广播事件

多个 Session 可以并发运行。同一 Session 无论有多少 Branch，同时最多一个活动 Run。

### 3.3 `kaynine-providers`

内部模块：

```text
openai
openai_compatible
anthropic
http
sse
retry
testing
```

OpenAI Responses 与 OpenAI-compatible 可以共享 HTTP 和流解析实现，但配置和能力声明保持独立。通过 Cargo features 控制需要编译的 Provider，未来新增 Provider 继续放入本 crate。

### 3.4 `kaynine-store`

首版提供 `sqlite` 模块。未来 PostgreSQL、内存或远程实现继续作为本 crate 的模块，并通过 features 隔离依赖。所有后端必须通过同一套 Store Conformance Tests。

### 3.5 `kaynine-tools`

提供通用工具辅助类型以及可选的文件、进程和 Coding Tool Pack。产品专属工具留在产品仓库中。

## 4. 领域模型

领域层级为：

```text
Session
└─ Branch
   └─ Run
      ├─ Turn 1
      ├─ Turn 2
      └─ ...
```

### 4.1 Agent Definition

`AgentDefinition` 描述产品提供的 Agent 配置：

- 稳定 ID 和版本
- 默认模型与推理等级
- Prompt Layers
- Context Providers
- 可用 Tools
- Policy 与审批处理器
- 上下文和压缩配置

Trait Object 和闭包不持久化。Session 只保存 Definition ID 与版本，应用启动时负责重新注册匹配的 Definition。缺失或版本不兼容时，Session 可读取，但不能开始新 Run。

### 4.2 Session 与 Branch

Session 是长期会话容器，保存：

- Agent Definition ID 和版本
- 默认 Model Reference
- 创建和更新时间
- 产品命名空间下的 Metadata

Branch 只保存自己的 Head Entry。Fork 指向既有 Entry，不复制历史消息。Entry 通过 `parent_entry_id` 组成 Session 内的树。

Session 不保存全局“当前 Branch”。当前选中的 Branch 属于宿主 UI 状态；每个 Run 命令必须显式携带 `branch_id`。这样未来多个客户端浏览同一 Session 时不会互相切换对方的 Branch。

### 4.3 Run 与 Turn

Run 从一条 User Message 开始，持续到 Agent 不再调用工具且没有待处理 Steer。终态为：

- `completed`
- `cancelled`
- `failed`
- `interrupted`

Turn 表示一次 Provider 请求及其返回的 Assistant Message。包含 Tool Call 时，工具批次完成后进入下一 Turn。

### 4.4 Message 与内容块

消息类型：

- `User`
- `Assistant`
- `ToolResult`
- `Summary`

产品 UI 状态不伪装为模型消息。产品自定义 Metadata 与模型上下文分开保存。

Provider 无关的内容块：

```rust
enum ContentBlock {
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
```

`provider_state` 保存签名或加密 Reasoning 等 Provider 特有数据。切换 Provider 时，目标 Provider 无法使用的状态会被剥离；普通文本和可见 Reasoning 保留。

工具参数使用 JSON 值，并在执行前依据 Tool 的 JSON Schema 验证。

## 5. 事件与一致性

### 5.1 权威事件

以下事件写入 SQLite：

- User Message 已接受
- Run 和 Turn 开始、结束
- 完整 Assistant Message
- Tool Call 已计划
- 权限决定和审批结果
- Tool 最终结果
- 被声明为可持久化的 Context Snapshot
- Model 变更
- Branch Fork
- Summary Checkpoint
- Run 终态

### 5.2 实时事件

以下事件只发给当前订阅者：

- Text 和 Reasoning Delta
- Tool Progress
- 等待审批
- Retry 倒计时
- 取消处理中

Token Delta 不逐条写入 SQLite。

### 5.3 事件顺序

```rust
struct EventEnvelope<E> {
    session_id: SessionId,
    branch_id: BranchId,
    run_id: Option<RunId>,
    revision: u64,
    run_seq: Option<u64>,
    payload: E,
}
```

- `revision` 是最近一次成功持久化后的 Session 版本，只在事务提交后递增。
- `run_seq` 是当前 Run 内所有实时事件的严格递增顺序。
- 新订阅者先原子获得 Snapshot，再接收 Snapshot 之后的事件。
- 宿主落后时通过新 Snapshot 恢复权威状态，不重放已经丢失的 Delta。

### 5.4 不变量

- User Message 必须先落库，才能调用模型。
- Assistant Tool Call 必须先落库，才能执行工具。
- 每个 Tool Call 必须有且只有一个终态，包括参数错误、拒绝和取消。
- 并行工具可按完成顺序发进度，但 Tool Result 按模型原始调用顺序进入上下文。
- Provider 请求失败或取消时，不得生成伪造的完整 Assistant Message。
- Tool 已执行但结果未提交时，状态为 `in_doubt`，有副作用的工具不得自动重试。
- 流式 Assistant 文本在完成前不属于权威历史；崩溃时允许丢弃。

## 6. Provider 设计

### 6.1 Provider 接口

```rust
trait ModelProvider: Send + Sync {
    fn id(&self) -> ProviderId;

    async fn capabilities(
        &self,
        model: &ModelId,
    ) -> Result<ModelCapabilities, ProviderError>;

    async fn stream(
        &self,
        request: ModelRequest,
        credentials: &dyn CredentialProvider,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError>;
}
```

Provider Registry 将稳定 Provider ID 映射到实现：

```text
openai             → OpenAI Responses
openai-compatible  → 可配置 Base URL、Headers 和能力
anthropic          → Anthropic Messages
```

### 6.2 统一请求

```rust
struct ModelRequest {
    model: ModelId,
    system_prompt: String,
    messages: Vec<ModelMessage>,
    tools: Vec<ToolSpec>,
    reasoning: ReasoningLevel,
    generation: GenerationOptions,
    provider_options: Value,
}
```

`provider_options` 按 Provider ID 分区并由对应 Adapter 校验，避免把所有厂商特性加入公共最小接口。

### 6.3 统一流事件

```rust
enum ProviderEvent {
    ResponseStarted,
    TextDelta { block: u32, text: String },
    ReasoningDelta { block: u32, text: String },
    ToolCallStarted { block: u32, id: String, name: String },
    ToolCallArgumentsDelta { block: u32, json: String },
    UsageUpdated(Usage),
    ResponseCompleted { finish_reason: FinishReason },
}
```

Provider Adapter 负责 HTTP、SSE 和厂商格式转换。Core 中的 `ResponseAssembler` 负责校验事件顺序、增量组装内容、检测未闭合内容块，并生成唯一的完整 Assistant Message。

### 6.4 凭据

```rust
trait CredentialProvider: Send + Sync {
    async fn resolve(
        &self,
        request: CredentialRequest,
    ) -> Result<Credentials, CredentialError>;
}
```

每次 HTTP 尝试前动态调用。框架不缓存、不持久化、不记录凭据。产品可以连接系统钥匙串、账户服务、环境变量或短期 Token 服务。

### 6.5 重试与错误

- DNS、连接失败、429 和部分 5xx 可以按 Provider 建议退避。
- 只有尚未收到语义输出时可以透明重试。
- 收到文本、Reasoning 或 Tool Call Delta 后不得自动重放请求。
- 错误归一化为认证、限流、上下文超限、无效请求、网络、协议、取消和未知。
- 原始响应只允许进入经过截断和脱敏的 Diagnostics。

## 7. Run 数据流与 Steer

一次 `start_run`：

```text
1. Session Actor 接受命令
2. SQLite 写入 User Message 与 run_started
3. 从 Branch Head 重建消息链
4. 执行 PromptLayer 和 ContextProvider
5. 检查上下文预算，必要时压缩
6. CredentialProvider 解析凭据
7. ModelProvider 开始流式请求
8. Delta 作为实时事件发给宿主
9. 完整 Assistant Message 落库
10. 无 Tool Call 时检查 Steer 队列
11. 有 Tool Call 时：参数校验、权限决策、执行、持久化结果
12. 工具批次结束后注入排队的 Steer
13. 开始下一 Turn，或写入 run_completed
```

Steer 语义：

- Steer 不是 Cancel。
- Steer 不跳过当前 Assistant 已经请求的工具。
- Steer 到达时立即持久化为排队输入。
- 当前工具批次全部进入终态后，按到达顺序一次性注入下一 Turn。
- 没有工具时，在当前模型响应完成后注入。
- Run 崩溃后，尚未应用的 Steer 标记为 `unapplied`，不会自动开始新 Run。
- 需要立即停止时，宿主调用 `cancel`。

## 8. 工具、权限与取消

### 8.1 工具生命周期

```rust
trait Tool: Send + Sync {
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

`prepare` 只做参数验证、规范化、路径解析和能力声明，不产生外部副作用。

### 8.2 能力

```rust
enum Capability {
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
```

### 8.3 Policy

```rust
trait Policy: Send + Sync {
    async fn evaluate(
        &self,
        request: PolicyRequest,
    ) -> Result<Decision, PolicyError>;
}

enum Decision {
    Allow,
    Deny { reason: String },
    Ask { request: ApprovalRequest },
}
```

决策优先级：

```text
产品硬拒绝
→ 精确持久授权
→ Session 授权
→ 产品预授权策略
→ 默认策略
```

默认是安全模式。产品可显式提供自主模式，在指定范围内直接 `Allow`。如果返回 `Ask` 但宿主未注入审批处理器，则 Fail Closed。

### 8.4 并发

- 工具默认 `Sequential`。
- 只有显式声明 `ParallelSafe` 的工具可以并发。
- 一个批次出现任意 `Sequential` 工具时，整个批次顺序执行。
- 工具进度是实时事件，不写入权威消息历史。

### 8.5 取消

取消 Token 形成以下层级：

```text
Session Shutdown
└─ Run
   ├─ Provider Request
   └─ Tool Batch
      ├─ Tool A
      └─ Tool B
```

`cancel(run_id)` 幂等。内置进程工具必须终止子进程组。自定义 Tool 必须遵守协作式取消契约；无法确认是否完成的副作用操作进入 `in_doubt`。

Policy 是行为控制层，不是操作系统安全边界。不可信代码仍需容器、VM 或系统 Sandbox。

## 9. Prompt、Context 与 Skill

### 9.1 Prompt Layer

```rust
trait PromptLayer: Send + Sync {
    fn id(&self) -> &str;
    fn priority(&self) -> i32;

    async fn render(
        &self,
        context: &PromptContext,
    ) -> Result<Option<PromptFragment>, PromptError>;
}
```

默认顺序：

```text
框架基础约束
→ Agent Definition
→ 产品规则
→ Skill 目录
→ Session 上下文
→ 当前 Turn 动态上下文
```

同优先级按注册顺序执行，输出必须确定。

### 9.2 Context Provider

```rust
trait ContextProvider: Send + Sync {
    async fn load(
        &self,
        request: ContextRequest,
    ) -> Result<Vec<ContextItem>, ContextError>;
}
```

每个 Context Item 声明：

- 来源和版本
- 字节或 Token 预算
- 是否允许持久化
- 失败时忽略、警告或阻止 Run
- 是否允许发送给当前 Provider

每个 Turn 开始前创建一次 Context Snapshot。工具执行期间不会改变当前 Turn 已构建的模型输入。

### 9.3 Skill

Skill 首版只包含名称、描述、指令和来源。支持产品直接注册，也支持从受信目录读取 `SKILL.md`。Skill 不加载动态代码；需要执行的能力必须注册为 Tool，并经过 Policy。

Agent Definition 可以声明始终启用的 Skill。其他 Skill 只把名称与描述加入模型可见目录；模型通过框架内置、无副作用的 `activate_skill` 工具读取完整指令。激活结果作为普通 Tool Result 进入当前上下文和会话历史。同一个 Skill 在一个 Run 中重复激活时返回简短的“已激活”结果，不再次返回完整指令。

## 10. 上下文预算与压缩

模型能力至少包含：

```rust
struct ModelCapabilities {
    context_tokens: u32,
    max_output_tokens: u32,
    supports_tools: bool,
    supports_images: bool,
    supports_reasoning: bool,
}
```

输入预算：

```text
Context Window
- 预留输出
- Tool Schemas
- System Prompt
- 安全余量
= 可用消息预算
```

达到压缩阈值后：

1. 选择最旧的连续 Turn。
2. 不拆分 Assistant Tool Call 与对应 Tool Results。
3. 保留最近若干完整 Turn。
4. 使用无工具的独立模型请求生成摘要。
5. 确认响应完整且未被长度截断。
6. 保存 Summary Checkpoint。
7. 后续上下文使用摘要与 Checkpoint 后的消息。

原始消息不会删除。Summary 保存覆盖范围、源内容 Hash、Provider、Model、Prompt 版本、Usage 和文本。Fork 到 Summary 覆盖范围之前时，为该 Branch 重新计算摘要。

压缩失败时不静默删除上下文。重试后仍超预算，则 Run 以 `ContextBudgetExceeded` 失败。

## 11. SQLite Store

采用追加事件日志和事务内投影：

```text
session_events   权威事件日志
sessions         Session 列表投影
branches         Branch 与 Head
entries          消息树
runs             Run 状态
turns            Provider Turn
tool_calls       Tool 状态与 in_doubt
summaries        Summary Checkpoint
approval_records 审批审计
policy_grants    可复用授权
blobs            图片与二进制内容
writer_leases    Session 写入租约
command_results  幂等命令结果
```

每次状态变更在一个事务中：

1. 校验 Expected Revision。
2. 追加 `session_events`。
3. 更新投影表。
4. 更新 Branch Head。
5. Revision 加一。
6. Commit。
7. Commit 成功后广播事件。

约束：

- 开启 WAL、Foreign Keys 和 Busy Timeout。
- Schema 变更通过递增 Migration。
- 命令可携带 `command_id`，重复提交返回原结果。
- Writer Lease 防止两个进程同时拥有同一 Session。
- Writer Lease 包含 `owner_id`、过期时间和递增 Generation；Actor 定期续租，每次写事务校验 Generation，只有租约过期后才能由新 Runtime 接管并执行恢复。
- 事务同时校验 Lease 和 Revision；冲突返回 `SessionBusy` 或 `RevisionConflict`。
- Blob 按内容 Hash 去重，消息只保存 `BinaryRef`。
- 产品 Metadata 使用命名空间和版本化 JSON。
- 持久授权按产品命名空间、Agent Definition、Capability 指纹和授权范围隔离，不能跨产品意外复用。

恢复规则：

- 未结束 Run 转为 `interrupted`。
- 已计划但没有结果的 Tool Call 转为 `in_doubt`。
- 等待中的审批过期。
- 未应用 Steer 保留为 `unapplied`。
- 不自动重试模型请求或副作用工具。

## 12. AgentService 与订阅

主要 API：

```rust
create_session(request) -> SessionSnapshot
list_sessions(query) -> Vec<SessionSummary>
get_snapshot(session_id) -> SessionSnapshot
list_branches(session_id) -> Vec<BranchSummary>
fork_branch(request) -> BranchSnapshot
update_session(request) -> SessionSnapshot

start_run(request) -> RunAccepted
steer(request) -> SteerAccepted
cancel(run_id) -> CancelOutcome

watch_session(session_id) -> SessionSubscription
release_session(session_id) -> ReleaseOutcome
shutdown(grace_period) -> ShutdownReport
```

`start_run` 在 User Message 和 `run_started` 成功提交后立即返回。

`start_run` 必须指定 `session_id` 和 `branch_id`。`update_session` 用于在没有活动 Run 时变更默认模型、推理等级或产品 Metadata；模型变更会写入权威事件。宿主自己保存当前浏览的 Branch。

`release_session` 只释放空闲 Session Actor 和 Writer Lease，不删除持久化数据；存在活动 Run 时返回 `RunAlreadyActive`。`shutdown` 用于宿主退出：停止接受新命令、请求取消活动 Run、在给定宽限期内刷新 Store，并报告未确认结束的操作。

订阅第一项是权威 Snapshot：

```rust
enum SubscriptionItem {
    Snapshot(SessionSnapshot),
    Event(EventEnvelope),
    ResyncRequired,
}
```

若宿主消费过慢导致实时事件丢失，Runtime 返回 `ResyncRequired` 并提供新 Snapshot。框架不无限缓存 Delta。

所有宿主可见的命令、Snapshot、Error 和 Event DTO 都必须支持 Serde。v0.1 保证领域语义稳定，但不承诺任何网络 Wire Format。

## 13. 错误与可观测性

公共错误分类：

```rust
enum KaynineError {
    InvalidRequest,
    SessionNotFound,
    SessionBusy,
    RunAlreadyActive,
    RevisionConflict,
    Provider(ProviderError),
    Tool(ToolError),
    Policy(PolicyError),
    Store(StoreError),
    Cancelled,
    Internal,
}
```

行为：

- 命令无效时直接返回错误，不创建 Run。
- Provider 失败时持久化 `run_failed`。
- Tool 失败时生成 `is_error` Tool Result，Agent 可以继续处理。
- 权限拒绝作为结构化 Tool Error 返回模型。
- Listener 失败不能破坏 Session Actor。
- 公共异步边界不使用 Panic 表示预期错误。

使用 `tracing` 输出 Session、Branch、Run、Turn、Provider、Model、Tool、Duration 和 Usage 等结构化字段。默认不记录 Prompt、模型正文、工具参数、凭据或文件内容。产品必须显式启用内容采集。

## 14. 测试策略

### 14.1 Core 状态机

- Provider Event 乱序和不完整内容块
- Tool 参数解析失败
- 多 Tool 并行完成与确定性结果顺序
- Cancel 与 Steer 竞争
- 每个 Tool Call 恰好一个终态
- Provider 已产生语义输出后的禁止重试

### 14.2 Provider 契约

- 本地 Mock HTTP/SSE 和录制 Fixture
- 任意流拆包、Unicode、Usage、Reasoning 和 Tool Call
- 限流、错误体、连接中断与取消
- 真实 API 测试只在显式提供凭据时手动运行

### 14.3 Store Conformance

- Append、Fork、Revision Conflict、Lease、Migration 和 Blob
- 在每个事务边界注入故障后重新打开数据库
- Event Log 与 Projection 一致性
- 重复 `command_id` 的幂等性

### 14.4 Policy

- 硬拒绝优先级
- Session 与持久授权
- 自主模式预授权
- 无审批处理器时 Fail Closed
- 文件路径和网络 Origin 匹配

### 14.5 跨平台工具

- macOS、Windows、Linux 的路径处理
- 子进程组取消和超时
- 文件原子写入
- 并发读与顺序写

提供一个独立的最小 Tauri 示例消费者用于证明宿主集成，但不产生 Tauri 适配 crate。

## 15. v0.1 验收标准

- 最小 Tauri 示例可创建、恢复 Session，并在指定 Entry 上 Fork Branch。
- OpenAI、Anthropic 和 OpenAI-compatible 可以流式对话并调用产品工具。
- 工具支持安全的并行执行、Policy、可选审批、取消和进度事件。
- 产品可配置无用户审批的预授权自主模式。
- 活动 Run 可以接收 Steer，并在安全点按顺序注入。
- SQLite 在进程崩溃后恢复到一致状态，不自动重放不确定副作用。
- 接近上下文上限时自动生成可验证的 Summary Checkpoint。
- macOS、Windows 和 Linux 通过相同的 Core、Store、Policy 与 Tool 契约测试。
- 所有宿主可见 DTO 可序列化，CLI 或 Server 适配不要求修改 Core 和 Runtime。

## 16. 实施顺序

1. 建立 Workspace、领域 ID、消息、事件、错误和 Fake Provider。
2. 实现 Provider 无关的 Agent Loop 与确定性 `ResponseAssembler`。
3. 实现 SQLite Event Log、Projection、Branch、Lease 和恢复。
4. 实现 Runtime、Session Actor、Snapshot 和 Subscription。
5. 实现 Tool、Policy、Approval、Cancel 和 Steer。
6. 实现 OpenAI Responses 与 OpenAI-compatible。
7. 实现 Anthropic Messages。
8. 实现 PromptLayer、ContextProvider 和 Skill。
9. 实现上下文预算与 Compaction。
10. 完成跨平台验证和最小 Tauri 示例。

详细任务拆分、测试先后顺序和具体依赖选择在设计复审通过后另行形成实施计划。
