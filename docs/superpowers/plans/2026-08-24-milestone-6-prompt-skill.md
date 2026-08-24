# 里程碑六:Prompt、Context 与 Skill 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 落实规格 §9 与 §16 阶段 8:`PromptLayer`(优先级渲染、确定性、框架基础层 v0.1 为空)、`ContextProvider`(预算/持久化/失败策略/Provider 许可声明,每 Turn 快照)、Skill(注册表 + SKILL.md 目录加载 + 内置 `activate_skill` 工具,含 `activated_in_run`/`visible_in_current_context` 跟踪),并接入 Agent Loop 每 Turn 组装 system prompt。

**Architecture:** core 新增 `prompt.rs`、`context.rs`、`skill.rs`。`PromptComposer` 持有 layers + context providers + skill registry,由 loop 在**每个 Turn 开始**调用 `render(PromptContext)` 生成该 Turn 的 system_prompt(替换 LoopParams.system_prompt 静态字段为 composer;无层时回退原字符串)。Skill 目录以 PromptLayer 形式注入模型可见列表;`activate_skill` 是 core 提供的 Tool,持有每 Run 激活状态。runtime 的 StartRunRequest 增加 prompt/skills 配置。

**规格对照:** SPEC §9 全节。

**执行方式:** 单实现批次 + 合并评审。

---

## Task 1: 端口与类型

- `prompt.rs`:`PromptLayer`(§9.1 签名:id/priority/render→Option<PromptFragment>)、`PromptFragment{ content }`、`PromptContext{ session_id, run_id, turn, definition_id, skill_catalog: Vec<SkillSummary> }`、`PromptComposer::render(ctx) -> Result<String, PromptError>`:按 priority 升序(同 priority 按注册序)拼接非空 fragment("".join("\n\n")),确定性;`FrameworkBaseLayer`(v0.1 空——render 返回 None)。
- `context.rs`:`ContextProvider`(§9.2)、`ContextItem{ source, version, text, budget_tokens: Option<u64>, persistable: bool, allowed_providers: Option<Vec<ProviderId>>, failure: ContextFailurePolicy }`、`ContextFailurePolicy{Ignore,Warn,Block}`、`ContextRequest{session_id, run_id, turn}`;`load_context(providers, req) -> Result<Vec<ContextItem>, ContextError>`:Block 失败→Err;预算截断(item 超预算按字符 ≈4 chars/token 截断加省略标记)。
- `skill.rs`:`Skill{name, description, instructions, source}`、`SkillSummary`、`SkillRegistry{ skills: BTreeMap<String, Skill> }`(register/list/get/from_directory(path):每个子目录读 SKILL.md,description=首个非空行去 `#` 前缀,instructions=全文,source=路径;缺失目录→空)、`SkillActivationState{ activated: Mutex<HashMap<String,String /*version-hash*/>> }`、`ActivateSkillTool`(impl Tool:spec name="activate_skill", schema {"name"};prepare 校验存在;execute:未激活或版本变化→全文 `Skill instructions: ...` 并记录;已激活→`已激活: {name}`。visibility 跟踪 v0.1=activated 即可见,压缩联动留 M7(记录))。

## Task 2: loop 集成

- `LoopParams`:`system_prompt: String` 保留为无 composer 时的回退;新增 `prompt: Option<Arc<PromptComposer>>`、`context: Option<Vec<Arc<dyn ContextProvider>>>`(composer 内含亦可——决定:PromptComposer 持 providers,单一字段)。每 Turn:system_prompt = composer.render(ctx)?;ctx.allowed_providers 过滤与当前 provider 不符的 context item(不进入 prompt)。
- RunHooks 不变(prompt 渲染失败→Run Failed{Prompt})。
- runtime StartRunRequest 增 `prompt: Option<Arc<PromptComposer>>`(None→回退 system_prompt)。

## Task 3: 测试与验证

- prompt:优先级顺序(乱序注册)、同优先级注册序、None fragment 跳过、确定性(两次 render 相同)、FrameworkBaseLayer 空;
- context:Block 失败阻断、Ignore/Warn 降级、预算截断、allowed_providers 过滤;
- skill:目录加载(SKILL.md 解析)、未知 skill 错误结果、首次激活全文+重复激活短回复、版本变化重新全文(改 registry 内容模拟)、activate_skill 计入有效工具集(capability 校验已由既有 validate 覆盖);
- loop 集成:多 Turn 每次请求 system_prompt 含 turn 号(动态层);provider.requests 断言;
- runtime:带 composer 的 start_run 端到端(FakeProvider)。
- 验证:fmt/clippy/全测;SPEC §9 逐条自查。

## 已知简化

- `visible_in_current_context` v0.1 语义 = 已激活(M7 压缩联动时扩展)
- ContextItem 持久化(persistable 快照落库)留 M7 与压缩一起做(§5.1 列为可持久化事件)
- SKILL.md 无 frontmatter 解析(首行描述约定)
