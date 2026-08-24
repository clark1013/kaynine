# Kaynine Agent Framework 设计规格

日期：2026-08-24
状态：审计修订版，等待书面规格复审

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
- Session 删除、回收站与删除恢复
- Blob 垃圾回收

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
- `ModelProvider`、`TokenCounter`、`CompactionModelSelector`、`Tool`、`Policy`、`CredentialProvider`、`SessionStore`、`PromptLayer` 和 `ContextProvider` 等端口 trait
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
- 管理 Session Actor、活动 Run、持久化 Steer 队列和订阅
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
- Policy 与审批模式及超时
- 上下文和压缩配置

Trait Object 和闭包不持久化。Session 只保存 Definition ID 与版本，应用启动时负责重新注册匹配的 Definition。缺失或版本不兼容时，Session 可读取，但不能开始新 Run。

### 4.2 Session 与 Branch

Session 是长期会话容器，保存：

- Agent Definition ID 和版本
- 默认 Model Reference
- 创建和更新时间
- 产品命名空间下的 Metadata

Branch 只保存自己的 Head Entry。Fork 指向既有 Entry，不复制历史消息。Entry 通过 `parent_entry_id` 组成 Session 内的树。

`fork_branch` 是纯元数据事务，不调用模型、不做 Token 计数，也不解析凭据。`from_entry_id` 必须属于同一 Session，且是源 Branch Head 的祖先或 Head 本身。v0.1 在该 Session 存在活动 Run 时拒绝 Fork。若 Fork 点使现有 Summary Checkpoint 不再适用，新 Branch 不继承该摘要，并标记 `needs_compaction`；真正的压缩在下一次 `start_run` 中按需执行。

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

完整 Assistant Message 额外记录完成状态。纯文本或 Reasoning 因输出上限结束、且所有内容块都已闭合时，可作为 `truncated` 消息持久化，并以包含该 Finish Reason 的 `completed` 结束 Run；存在未闭合或无效 Tool Call 参数时，不得把该响应持久化成可执行 Assistant Message，也不得执行其中任何 Tool Call，Run 以 Provider 协议或输出截断错误结束。`error`、`cancelled`、连接中断等未完整组装的 Assistant 响应只作为诊断信息，不进入权威消息链。

## 5. 事件与一致性

### 5.1 权威事件

以下事件写入 SQLite：

- User Message 已接受
- Run 和 Turn 开始、结束
- 完整 Assistant Message
- Tool Call 已计划
- 权限决定、审批请求和审批结果
- Tool 最终结果
- Steer 已排队和已应用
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

- 每个权威事件分配一个唯一、连续递增的 `revision`；同一事务写入 `k` 个事件时原子分配连续的 `k` 个 Revision，Snapshot 的 `current_revision` 是该事务最后一个 Revision。
- 实时事件的 `revision` 取发出时最近一次已提交的 Revision，本身不推进 Revision。
- `run_seq` 由 Session Actor 分配，是当前 Run 内所有权威事件和实时事件共享的严格递增序号，而不是仅用于 Delta。
- 新订阅者先原子获得 Snapshot，再接收 Snapshot 之后的事件。
- 同一 Run 的渲染顺序以 `run_seq` 为准；Session 级非 Run 事件以 `revision` 为准。Revision 只表达提交顺序，不能替代同一 Run 中实时事件的顺序。
- Snapshot 包含 `current_revision` 以及活动 Run 的 `last_run_seq`。宿主落后时丢弃所有未完成的本地流式片段，通过新 Snapshot 恢复权威状态，之后只应用更大的序号，不重放已经丢失的 Delta。

### 5.4 不变量

- User Message 必须先落库，才能调用模型。
- Assistant Tool Call 必须先落库，才能执行工具。
- 每个已持久化 Tool Call 必须有且只有一个执行终态，并且权威消息链中必须有且只有一个对应的终态 Tool Result Entry；参数错误、拒绝、取消和 `in_doubt` 也不例外。
- 并行工具可按完成顺序发进度，但 Tool Result 按模型原始调用顺序进入上下文。
- Provider 请求失败或取消时，不得生成伪造的 Assistant Message；这不禁止为已经持久化的 Tool Call 生成协议必需的合成 Tool Result。
- Tool 已执行但结果未提交时，状态为 `in_doubt`，有副作用的工具不得自动重试。
- 流式 Assistant 文本在完成前不属于权威历史；崩溃时允许丢弃。

执行状态与对话投影分开表达。正常结果保存真实 Tool Output；无法得到真实结果时，Runtime 必须在同一恢复或取消事务中，按照原 Assistant Message 的 Tool Call 顺序写入持久化的合成 `ToolResult { is_error: true }`：

- 已开始执行但结果是否提交无法确认：`in_doubt`，模型可见说明为“工具可能已经执行，但未记录到结果，不得假定可以安全重试”。
- 取消前尚未开始执行：`cancelled`，模型可见说明为“工具在执行前被取消”。
- 参数、权限或工具执行明确失败：保存对应的结构化错误。

合成结果是权威 Entry，不允许 Provider Adapter 在每次重建时临时补造。新 Runtime 获取 Writer Lease 后，必须先用一个恢复事务关闭未完成 Run、审批和 Tool Call，并补齐 Tool Result，再接受该 Session 的新命令。消息链投影在发起 Provider 请求前执行完整性校验；若仍存在悬空 Tool Call，返回内部一致性错误而不是调用 Provider。

## 6. Provider 设计

### 6.1 Provider 接口

```rust
trait ModelProvider: Send + Sync {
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

trait TokenCounter: Send + Sync {
    async fn count_input(
        &self,
        request: &ModelRequest,
        credentials: &dyn CredentialProvider,
        cancel: CancellationToken,
    ) -> Result<TokenMeasurement, ProviderError>;
}
```

每个 Provider Adapter 同时提供流请求和输入计数实现。`count_input` 对 Adapter 最终将序列化的请求计数，而不是对抽象消息的局部字段计数；允许使用厂商计数端点，因此它和 `stream` 一样可能解析凭据并发起网络请求。

Provider Registry 将稳定 Provider ID 映射到实现：

```text
openai             → OpenAI Responses
openai-compatible  → 可配置 Base URL、Headers 和能力
anthropic          → Anthropic Messages
```

### 6.2 能力解析

`ModelCapabilities` 按以下优先级解析：

```text
产品显式配置覆盖
→ Kaynine 随版本发布的静态能力目录
→ Provider 可选的远程发现
```

缓存键至少包含 Provider ID、Model ID 和 Provider 配置 Revision；配置更新立即使缓存失效。远程发现失败不能把未知能力猜成已支持。OpenAI-compatible 的未知模型必须由产品提供上下文窗口和能力描述，不能仅凭模型名称推断。

如果有效 Tool Spec 非空但 `supports_tools = false`、最终请求包含图片但 `supports_images = false`，或本次请求启用 Reasoning 但 `supports_reasoning = false`，Run 在调用模型前以 `ModelCapabilityMismatch` 失败。Core 不能静默剥离现有内容或能力；调用者只能通过显式 Run 配置关闭尚未进入历史的可选功能。框架内置的 `activate_skill` 也计入有效工具集合。

### 6.3 统一请求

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

领域历史可以把每个 Tool Result 保存为独立 Entry。Provider Adapter 必须按目标协议把连续结果投影成正确的厂商消息结构，例如组合为同一个 User/Tool-Result 消息，同时保持 Tool Call ID 和原始调用顺序。该投影只改变传输格式，不改变领域 Entry。

`Usage` 表示 Provider 返回、用于展示和计费核对的实际使用量；它不等同于调用前的 `TokenMeasurement`，也不能被事后改写成预算估算值。Provider Adapter 可从成功响应中生成用于下一 Turn 的上下文计数锚点，但必须和模型、静态 Prompt Hash、Tool Schema Hash 及 Provider 配置 Revision 绑定，任一项变化后锚点失效并重新计数。Provider 的 Prompt Cache 字段单独归一化，不能和输入 Token 重复相加。

### 6.4 统一流事件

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

### 6.5 凭据

```rust
trait CredentialProvider: Send + Sync {
    async fn resolve(
        &self,
        request: CredentialRequest,
    ) -> Result<Credentials, CredentialError>;
}
```

每次网络尝试前动态调用，包括远程能力发现、Token 计数、压缩请求、主模型请求及其重试。一次 Run 不持有可跨请求复用的凭据快照。框架不缓存、不持久化、不记录凭据。产品可以连接系统钥匙串、账户服务、环境变量或短期 Token 服务。

### 6.6 重试与错误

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
4. 解析本次 Run 的有效 Model、Reasoning 和 ModelCapabilities，并校验能力
5. 执行 PromptLayer 和 ContextProvider，构建候选 ModelRequest
6. TokenCounter 对候选请求计数；需要网络时为该尝试单独解析凭据
7. 若超预算，由 CompactionModelSelector 选择压缩模型，按该模型的能力对压缩请求独立计数，为计数和生成请求分别解析凭据并保存 Summary Checkpoint
8. 从新 Head 和 Summary 重新构建 ModelRequest，再次解析能力并计数，直到确认预算满足或确定无法满足
9. ModelProvider 为主请求尝试解析凭据并开始流式响应
10. Delta 作为实时事件发给宿主
11. 完整 Assistant Message 落库
12. 有 Tool Call 时：参数校验、权限决策、执行、持久化结果
13. 在工具批次结束或无工具的 Assistant 响应结束后应用排队的 Steer
14. 重复步骤 3–13 开始下一 Turn，或写入 run_completed
```

`CompactionModelSelector` 由 Agent Definition 配置，默认返回当前 Run 的模型，也可以选择不同模型或不同 Provider。每个 Summary Checkpoint 持久化实际使用的 Provider、Model 和 Prompt 版本。压缩凭据解析或请求失败只使压缩失败，不得复用主请求凭据，也不得产生半完成 Summary。

Steer 语义：

- Steer 不是 Cancel。
- Steer 不跳过当前 Assistant 已经请求的工具。
- Steer 到达时立即写入 `queued_inputs`，状态为 `queued`；此时它还不是 Branch 上的 User Message Entry。
- 当前工具批次全部进入终态后，按到达顺序在一个事务中将该安全点已有的每个 Steer 分别写成 User Message Entry，并将相应队列项标记为 `applied`。它们属于同一个注入批次，但领域层不合并消息。
- 没有工具时，在当前模型响应完成后注入。
- Provider Adapter 可以在最终厂商请求中合并连续 User Message，以满足特定协议，但不能改写权威历史。
- Run 被取消或崩溃后，尚未应用的 Steer 标记为 `unapplied`，不会自动开始新 Run；Snapshot 必须让宿主能够查看并选择重新提交或忽略它们。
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

默认是安全模式。产品可显式提供自主模式，在指定范围内直接 `Allow`。审批模式为 `DisabledFailClosed` 或带有限超时的 `Interactive`；Policy 返回 `Ask` 但审批模式未启用时立即拒绝，不能退化为允许。

审批请求及绝对截止时间必须先持久化，才能广播“等待审批”。审批等待使用 Agent Definition 配置的大于零的有限超时，不允许无限存活；倒计时是实时事件。宿主通过 `resolve_approval` 提交允许或拒绝。相同 `command_id` 先执行幂等查询并返回原结果；其他在截止后到达的提交返回 `ApprovalExpired`。

等待审批期间：

- `Deny` 或超时将 Tool Call 结束为结构化错误，写入 `is_error` Tool Result，Agent Loop 可以继续。
- `cancel(run_id)` 立即关闭审批，写入取消 Tool Result，并结束 Run，不再发起后续模型请求。
- Runtime 崩溃后的恢复事务使等待中的审批过期，并按恢复规则补齐 Tool Result。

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

显式取消时，Runtime 等待正在执行的协作式取消完成，并为所有未完成 Tool Call 写入真实或合成 Tool Result，随后把 Run 置为 `cancelled`；即使消息链因此变得协议完整，也不得自动开始下一 Turn。

`shutdown(grace_period)` 先停止接受新命令并向活动 Run 发出协作式取消。在宽限期内完成上述取消事务的 Run 终态为 `cancelled`。宽限期耗尽时 Run 终态为 `interrupted`，未确认结果的工具进入 `in_doubt` 并获得合成 Tool Result；Runtime 尝试提交最终事务后释放资源。若进程无法完成提交，下一持有者在获取 Writer Lease 后执行相同恢复事务。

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

“框架基础约束”是一个显式、可检查、可版本化的 Prompt Layer，v0.1 默认内容为空。Kaynine 不注入未出现在有效 Prompt Snapshot 中的隐藏行为提示；Provider 为满足协议所做的角色和格式包装属于序列化规则，不属于该 Prompt Layer。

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

Agent Definition 可以声明始终启用的 Skill。其他 Skill 只把名称与描述加入模型可见目录；模型通过框架内置、无副作用的 `activate_skill` 工具读取完整指令。激活结果作为普通 Tool Result 进入当前上下文和会话历史。

Runtime 为每个 Skill 分别跟踪 `activated_in_run` 和 `visible_in_current_context`：

- 首次激活，或完整指令已被压缩出当前可见上下文时，`activate_skill` 返回完整指令。
- 只有已经激活且完整指令仍在本次模型输入中可见时，才返回简短的“已激活”结果。
- 压缩可以覆盖 Skill Tool Result，不要求永久豁免；覆盖后将可见状态置为 false，并在 Skill 目录中提示模型需要重新激活。
- Skill 版本变化后视为新的激活，不能沿用旧版本的可见状态。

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

trait CompactionModelSelector: Send + Sync {
    fn select(&self, context: &CompactionContext) -> Result<ModelRef, ContextError>;
}
```

输入预算：

```text
input_tokens(final serialized request)
+ reserved_output_tokens
+ safety_margin_tokens
<= context_window_tokens
```

其中最终请求计数必须覆盖 System Prompt、角色和消息包装、全部历史消息、Reasoning 及 Provider State、Tool Call 与 Tool Result、完整 Tool Schema、图片和文件，以及 Provider 协议开销。Tool Schema 和 System Prompt 已经包含在 `input_tokens` 时不得再次扣减。

```rust
enum TokenMeasurementSource {
    ExactProvider,
    ExactLocal,
    UsageCalibrated,
    Heuristic,
}

struct TokenMeasurement {
    input_tokens: u64,
    source: TokenMeasurementSource,
    safety_margin_tokens: u64,
}
```

计数策略按可靠性降级：

1. 优先调用 Provider 的精确计数能力，结果应包含文本、工具、图片和文件等最终请求内容。
2. 无远程计数能力时，使用与目标模型和序列化格式匹配的本地 Tokenizer。
3. 再次降级时，使用最近一次完整响应的 Provider Usage 校准历史前缀，只估算此后追加的内容。响应完成时更新锚点；模型、静态 Prompt、Tool Schema 或 Provider 配置变化时锚点失效。
4. 最后才使用保守启发式估算。字符数除以四仅可作为部分英文文本的基线，不能直接用于中文、图片、文件、Tool Schema 或协议包装；这些类型必须有独立的保守估算和更高安全余量。

安全余量由计数来源、模型能力和产品配置共同决定。越接近硬上限，越不能只依赖弱启发式结果；如果无法得到足够可信的计数，Runtime 应提前压缩或以 `ContextBudgetExceeded` 失败。OpenAI-compatible 模型必须显式配置 Context Window 和估算策略。

达到压缩阈值后：

1. 选择最旧的连续 Turn。
2. 不拆分 Assistant Tool Call 与对应 Tool Results。
3. 保留最近若干完整 Turn。
4. 使用无工具的独立模型请求生成摘要。
5. 确认响应完整且未被长度截断。
6. 保存 Summary Checkpoint。
7. 后续上下文使用摘要与 Checkpoint 后的消息。

每个 Turn 的压缩尝试次数有配置上限，且每个新 Checkpoint 都必须让重新测量的输入 Token 严格减少；否则立即停止并报告预算失败，避免压缩循环。

原始消息不会删除。Summary 保存覆盖范围、源内容 Hash、Provider、Model、Prompt 版本、Usage 和文本。

Fork 本身不重新计算摘要。Fork 点不兼容既有 Checkpoint 时，新 Branch 将摘要视为不可用并标记 `needs_compaction`；下一次 `start_run` 构建请求时再按上述流程懒执行压缩。

压缩失败时不静默删除上下文。若 Provider 在尚未产生任何语义输出前仍返回上下文超限，Runtime 可以强制重新计数、压缩并透明重试一次；已经出现 Text、Reasoning 或 Tool Call Delta 后禁止重放。重试后仍超预算，或没有可安全压缩的内容时，Run 以 `ContextBudgetExceeded` 失败。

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
approval_records 审批状态、截止时间与审计
queued_inputs    Steer 内容、到达顺序与应用状态
policy_grants    可复用授权
blobs            图片与二进制内容
writer_leases    Session 写入租约
command_results  幂等命令结果
```

每次状态变更在一个事务中：

1. 校验 Expected Revision。
2. 为全部待提交权威事件分配连续 Revision，并追加 `session_events`。
3. 更新投影表。
4. 更新 Branch Head。
5. 把 Session 的当前 Revision 更新为本事务最后一个 Revision。
6. Commit。
7. Commit 成功后广播事件。

约束：

- 开启 WAL、Foreign Keys 和 Busy Timeout。
- Schema 变更通过递增 Migration。
- 所有会产生持久化变更的外部命令必须携带 `command_id`，重复提交返回第一次提交的结果。
- Writer Lease 防止两个进程同时拥有同一 Session。
- Writer Lease 包含 `owner_id`、过期时间和递增 Generation；Actor 定期续租，每次写事务校验 Generation，只有租约过期后才能由新 Runtime 接管并执行恢复。
- 事务同时校验 Lease 和 Revision；冲突返回 `SessionBusy` 或 `RevisionConflict`。
- Blob 按内容 Hash 去重，消息只保存 `BinaryRef`；Blob 与首个引用它的 Entry 在同一事务提交，正常写入路径不得产生无引用 Blob。
- 产品 Metadata 使用命名空间和版本化 JSON。
- 持久授权按产品命名空间、Agent Definition、Capability 指纹和授权范围隔离，不能跨产品意外复用。

恢复规则：

- 未结束 Run 转为 `interrupted`。
- 等待中的审批先转为过期，并为对应 Tool Call 写入结构化错误结果。
- 其余已开始执行但没有结果的 Tool Call 转为 `in_doubt`；尚未开始的转为 `cancelled`；两者都写入对应的合成 Tool Result Entry。
- 未应用 Steer 保留为 `unapplied`。
- 不自动重试模型请求或副作用工具。

恢复动作在取得 Writer Lease 后、接受任何新命令前，以一个事务完成并按原始 Tool Call 顺序追加结果。恢复是幂等的：已经存在终态 Tool Result 的调用不再生成第二个结果。

v0.1 不提供 `delete_session`，也不回收内容寻址 Blob。未来加入删除时必须同时设计跨 Session 引用安全的引用计数或 Mark-and-Sweep GC，并定义撤销窗口；不能在当前存储模型上直接级联物理删除。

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
resolve_approval(request) -> ApprovalOutcome
cancel(request) -> CancelOutcome

watch_session(session_id) -> SessionSubscription
release_session(session_id) -> ReleaseOutcome
shutdown(grace_period) -> ShutdownReport
```

`start_run` 在 User Message 和 `run_started` 成功提交后立即返回。

`start_run` 必须指定 `session_id` 和 `branch_id`，并可携带仅对本次 Run 生效的 Model 和 Reasoning 覆盖；解析出的有效配置持久化到 Run，不修改 Session 默认值。`update_session` 用于在没有活动 Run 时变更默认模型、推理等级或产品 Metadata；模型变更会写入权威事件。宿主自己保存当前浏览的 Branch。

`command_id` 对 `create_session`、`fork_branch`、`update_session`、`start_run`、`steer`、`resolve_approval` 和 `cancel` 必填。它使用调用方生成的全局唯一 ID；Store 同时保存命令类型和规范化请求 Hash，同一 ID 携带不同命令或载荷时返回 `IdempotencyConflict`。列表、读取和订阅命令不携带 Command ID；`release_session` 与 `shutdown` 是进程生命周期操作，不进入持久化命令去重表。`cancel` 除 Command ID 去重外，在领域上也保持幂等。

`resolve_approval` 只接受仍处于等待状态且未超过截止时间的请求。`release_session` 只释放空闲 Session Actor 和 Writer Lease，不删除持久化数据；存在活动 Run 时返回 `RunAlreadyActive`。`shutdown` 用于宿主退出：停止接受新命令、请求取消活动 Run、在给定宽限期内刷新 Store，并分别报告已取消和仍为 `interrupted` 的 Run。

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

同步命令错误与异步 Run 失败分开建模。`KaynineError` 只描述命令接受、并发控制和服务边界错误：

```rust
enum KaynineError {
    InvalidRequest,
    SessionNotFound,
    SessionBusy,
    RunAlreadyActive,
    RevisionConflict,
    IdempotencyConflict,
    ApprovalExpired,
    Store(StoreError),
    Internal,
}

enum RunFailureReason {
    DefinitionUnavailable,
    ModelCapabilityMismatch {
        requirement: String,
        provider: ProviderId,
        model: ModelId,
    },
    ContextBudgetExceeded {
        measured_tokens: u64,
        available_tokens: u64,
        source: TokenMeasurementSource,
    },
    Provider(ProviderError),
    Prompt(PromptError),
    Context(ContextError),
    Store(StoreError),
    Internal,
}
```

行为：

- 命令无效时直接返回错误，不创建 Run。
- `start_run` 接受后的 Definition、能力、预算、Provider、Prompt 或 Context 失败，均以结构化 `RunFailureReason` 持久化 `run_failed`；不能再通过原命令的返回值报告。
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
- 取消和恢复为悬空 Tool Call 按原顺序生成且只生成一次持久化错误结果
- Provider 投影遇到悬空 Tool Call 时拒绝请求
- `truncated` 纯文本与不完整 Tool Call 的不同处理
- Provider 已产生语义输出后的禁止重试
- Skill 完整指令被压缩后再次激活会重新返回完整内容

### 14.2 Provider 契约

- 本地 Mock HTTP/SSE 和录制 Fixture
- 任意流拆包、Unicode、Usage、Reasoning 和 Tool Call
- 限流、错误体、连接中断与取消
- 厂商消息投影满足 Tool Call/Tool Result 配对和分组约束
- 精确计数覆盖 Prompt、Tool Schema、Reasoning、图片、文件和协议开销
- Usage 校准失效、启发式安全余量和上下文超限单次重试
- 不支持 Tool、图片或 Reasoning 时的 `ModelCapabilityMismatch`
- 能力覆盖优先级、配置 Revision 缓存失效，以及 OpenAI-compatible 未知模型拒绝
- 能力发现、Token 计数、压缩与主请求分别解析凭据且不跨请求复用
- 压缩模型不同于主模型时使用自己的能力、计数、凭据和持久化身份
- 真实 API 测试只在显式提供凭据时手动运行

### 14.3 Store Conformance

- Append、Fork、Revision Conflict、Lease、Migration 和 Blob
- 在每个事务边界注入故障后重新打开数据库
- Event Log 与 Projection 一致性
- 重复 `command_id` 的幂等性
- 相同 `command_id` 携带不同命令或请求 Hash 时返回 `IdempotencyConflict`
- 同事务多事件的连续 Revision 与跨持久/实时事件的 `run_seq`
- Steer 的 `queued → applied`，以及 Run 中断后的 `queued → unapplied` 状态转换
- Fork 不执行模型请求，摘要失效后只标记 `needs_compaction`
- Blob 与首个引用 Entry 的原子提交

### 14.4 Policy

- 硬拒绝优先级
- Session 与持久授权
- 自主模式预授权
- 审批模式禁用时 Fail Closed
- 审批允许、拒绝、超时、迟到响应和等待期间取消
- 文件路径和网络 Origin 匹配

### 14.5 Runtime 生命周期

- 获取 Writer Lease 后先恢复、再接受命令
- 宽限期内关闭为 `cancelled`，宽限期耗尽关闭为 `interrupted`
- 恢复事务中审批、Tool Call、Tool Result 和 Run 终态的一致性
- Snapshot 重同步时丢弃流式片段并从最后 `run_seq` 继续

### 14.6 跨平台工具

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
- SQLite 在进程崩溃后恢复到一致状态，所有已持久化 Tool Call 都有模型可消费的终态结果，且不自动重放不确定副作用。
- 接近上下文上限时，对最终 Provider 请求进行可追踪的精确或保守计数，并自动生成可验证的 Summary Checkpoint。
- Fork 不发起模型请求；失效摘要在新 Branch 下一次 Run 中懒重建。
- 审批等待支持持久化、有限超时、取消和迟到响应拒绝。
- Shutdown 的 `cancelled` 与 `interrupted` 终态可预测，下一 Runtime 能完成未提交的恢复事务。
- macOS、Windows 和 Linux 通过相同的 Core、Store、Policy 与 Tool 契约测试。
- 所有宿主可见 DTO 可序列化，CLI 或 Server 适配不要求修改 Core 和 Runtime。

## 16. 实施顺序

1. 建立 Workspace、领域 ID、消息、事件、错误、Fake Provider 和 Fake Token Counter。
2. 实现 Provider 无关的 Agent Loop、确定性 `ResponseAssembler`、悬空 Tool Call 校验和预算决策。
3. 实现 SQLite Event Log、Projection、Branch、Lease 和恢复。
4. 实现 Runtime、Session Actor、Snapshot 和 Subscription。
5. 实现 Tool、Policy、Approval、Cancel 和 Steer。
6. 实现 OpenAI Responses 与 OpenAI-compatible。
7. 实现 Anthropic Messages。
8. 实现 PromptLayer、ContextProvider 和 Skill。
9. 实现上下文预算与 Compaction。
10. 完成跨平台验证和最小 Tauri 示例。

详细任务拆分、测试先后顺序和具体依赖选择在设计复审通过后另行形成实施计划。
