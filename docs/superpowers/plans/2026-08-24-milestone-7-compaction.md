# 里程碑七:上下文预算与压缩 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 落实规格 §10 与 §16 阶段 9:`CompactionModelSelector`、压缩阈值触发、最旧连续 Turn 选择(不拆 ToolCall/Result 对)、保留近期 Turn、无工具独立摘要请求、截断校验、Summary Checkpoint 持久化、懒重建(fork 后 needs_compaction)、压缩尝试上限与"新 Checkpoint 必须严格减 token"防循环、Provider 上下文超限单次透明重试、`ModelMessage::Summary` 投影。

**Architecture:** core 新增 `compaction.rs`:`CompactionConfig`(trigger_ratio 0.8 / keep_recent_turns 4 / max_attempts 3)、`CompactionModelSelector`(默认当前模型)、`select_compaction_range`(以 User 消息为 Turn 边界,覆盖最旧前缀)、`apply_summary`(Entry 前缀→Summary 消息)、`generate_summary`(经 ModelProvider 无工具请求,Length 完成→失败)。loop 的预算分支改为:超阈值→压缩(经 hooks 持久化 SummaryCheckpoint)→重建链→重数,直到满足/上限/不再严格递减→`ContextBudgetExceeded`。Provider ContextOverflow(无语义输出前)→ 单次强制重数+压缩+重试。链投影新增 `Message::Summary → ModelMessage::Summary{text}`,三适配器映射为 user 文本消息。

**规格对照:** SPEC §10、§7 步骤 7-8、§4.4 Summary、§6.3 投影。M6 残留跟进:`visible_in_current_context` 接入压缩(activate_skill 的可见性=其 ToolResult entry 未被摘要覆盖——v0.1 简化保留,记录)。

**执行方式:** 单实现批次 + 合并评审。

---

## Task 1: core compaction 模块

- `CompactionConfig { trigger_ratio: f64, keep_recent_turns: usize, max_attempts: u32 }`(Default 0.8/4/3;Serde)。
- `trait CompactionModelSelector { fn select(&self, context: &CompactionContext) -> Result<ModelRef-ish (ModelId + Arc<dyn ModelProvider> 由 runtime 组合), ContextError> }`——core 内签名:`fn select_model(&self, current: &ModelId) -> ModelId`(默认实现 `CurrentModelSelector`);Provider 选择由 runtime 注入 map。
- `select_compaction_range(messages: &[Message], keep_recent_turns: usize) -> Option<(usize /*cover_len*/, usize /*retain_from*/)>`:Turn 边界 = User 消息位置(链首 User 起);保留最近 keep_recent_turns 个完整 Turn;可覆盖前缀必须非空且以 Turn 边界结束(不拆对,由边界保证);不足两个 Turn → None。
- `generate_summary(provider, credentials, cancel, config, covered: &[Message]) -> Result<String, ProviderError>`:构造无工具请求(system "总结对话",messages = covered 投影为交替 user/assistant 文本),stream→assemble;finish_reason Length 或 Invalid → Err(Protocol);Empty/失败原样 Err。
- `apply_summary(messages: &[Message], summary_text: &str, retain_from: usize) -> Vec<Message>`:`[Message::Summary{text}] + messages[retain_from..]`。
- `Message::Summary → ModelMessage::Summary { text }`(chain.rs 投影更新 + 三适配器:Summary → user 角色 text block;anthropic 经合并器)。
- 测试:边界选择(5 Turn 保留 4→覆盖 1;4 Turn 保留 4→None;User 起点对齐)、apply_summary 形状、generate_summary 用 FakeProvider(Length→Err;正常文本→Ok)、Summary serde/投影 roundtrip、适配器映射(wiremock 或序列化断言)。

## Task 2: loop 压缩循环

- `LoopParams` 增 `compaction: Option<CompactionConfig>`、`compaction_selector: Arc<dyn CompactionModelSelector>`(默认 CurrentModelSelector)、RunHooks 增 `on_summary_checkpoint(&self, summary: &SummaryRecord) -> Result<(), RunFailureReason>`(默认 Ok)。
- drive_turns 预算分支:Within 且 input > available * trigger_ratio → 预压缩?——规格:达到压缩阈值后压缩。实现:两级:1) `input > available*trigger_ratio` → 尝试压缩(即使 Within);2) Exceeded → 必须压缩。压缩循环(attempts < max):selector 选模型(runtime 已确保 provider map 含之;loop 只用当前 provider 生成摘要——v0.1 简化:摘要请求用当前 provider+选中 model id?provider.stream 以 request.model 为准,FakeProvider/真实 provider 可接受任意 model → 传选中模型)→ generate_summary(covered = chain 前 cover_len 的 Message 形态——loop 的 chain 是 ModelMessage!压缩对象应为领域消息:LoopParams.history 保存原始 Vec<Message>,loop 维护 `working: Vec<Message>`(从 history 起,追加本 Run 产生消息),chain 由 working 投影而来——重构 drive_turns:以 working 为源,每 Turn `chain = project_and_validate(&working)`(数量级可接受)→ on_summary_checkpoint(SummaryRecord{covered_until_entry: 无 entry 语义,用 hash?})——entry 映射:SummaryRecord 需要 EntryId;loop 层用位置近似?runtime 持久化需要真实 entry。简化:hook 收到 `(summary_text, covered_count, retain_from)`,runtime 构造 SummaryRecord(covered_until_entry = working[covered_count-1] 对应的 entry_id——runtime 侧 working 与 entry 对应关系:assistant/tool results 的 entry 由 hooks 持久化时生成,运行时映射 message→entry_id 在 RunHooksImpl 中维护(持久化时记录最后 N 个 entry)。v0.1 简化:covered_until_entry = 当前链尾 entry 的 parent 语义近似——用"covered 消息数"存进 SummaryRecord.source_hash 旁字段?**决策**:RunHooks 新签名 `on_summary_checkpoint(&self, summary: &SummaryPayload) ` 其中 `SummaryPayload { text: String, covered_message_count: usize, retain_from: usize, source_hash: String, usage: Usage }`;runtime 由 covered_message_count + 自身维护的 message→entry 映射(每次 persist 时 push entry_id)得到 covered_until_entry。映射:runtime 在 on_assistant_message/on_tool_results/on_steer_applied 时把新 entry_id 顺序 push 到 Vec<EntryId>,与 working 消息追加一一对应(history 部分:load_chain 时已知)。)
  - 生成成功 → hooks → working = apply_summary(working, text, retain_from) → chain 重建 → 重新计数:若新 input < 上次 input(严格递减守卫)且 Within → 继续正常流;仍超 → attempts++ 循环;不递减 → 立即 Failed(ContextBudgetExceeded)。
  - generate_summary 失败 → attempts++(重试同轮上限内);超限 → Failed(ContextBudgetExceeded)。压缩失败不静默删上下文(working 不动)。
- Provider ContextOverflow(stream 调用返回 Err 且无语义输出)→ 若本 Run 未做过 overflow 重试:强制一次压缩(忽略 trigger)→ 重新计数 → 重试 stream 一次;再失败 → Failed。已产生 Delta 后不重试(既有规则)。
- 测试:超限→压缩→Within→完成(FakeProvider:摘要响应+正常响应);压缩后仍超且不递减→Failed;尝试上限;trigger 预压缩(input 超 80% 时压缩后继续);ContextOverflow 单次重试(脚本:Err(ContextOverflow)→ 摘要 → 成功;两次 Overflow→Failed);Summary 消息进入后续 provider 请求;on_summary_checkpoint 被调。

## Task 3: runtime 接线 + 懒重建

- StartRunRequest 增 `compaction: Option<CompactionConfig>`、`compaction_selector: Option<Arc<dyn CompactionModelSelector>>`;run task:working 初始 = load_chain(head) 的 messages + **apply_latest_valid_summary**(查 store summaries:该 branch 最新 checkpoint 且 covered_until_entry 在链上 → working 用 Summary 替换前缀——store 需查询 summaries:SessionStore 增 `list_summaries(branch_id)` + sqlite 实现;fork 场景 needs_compaction 分支同样适用:旧 checkpoint 的 covered_until 不在新链→不适用→全量,阈值触发新摘要)。
- RunHooksImpl 维护 message→entry 映射,实现 on_summary_checkpoint(SummaryRecord 持久化,revision 冲突重试同 approval 模式)。
- 测试(runtime,SqliteStore):大历史触发压缩→store 有 summaries 行且 branches.needs_compaction=0;fork 到摘要覆盖前(needs_compaction=1)→ 新 Run 生成新 checkpoint(旧不误用);压缩后继续对话正常。
- 验证:fmt/clippy/全测;SPEC §10 逐条自查(含"不静默删除""严格递减""上限""单次透明重试""原始消息不删除")。

## 已知简化

- 摘要请求始终走当前 provider(select 的模型 id 传入 request.model;跨 provider 摘要留后续)
- message→entry 映射仅覆盖本 Run 追加部分 + load_chain 历史(head 链);fork 深链按位置推导
- activate_skill 可见性未联动压缩(M6 已记录)
