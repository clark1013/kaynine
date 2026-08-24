# 里程碑五:Provider 适配层 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付 `kaynine-providers`:OpenAI Responses、Anthropic Messages、OpenAI-compatible 三个真实 Provider(SPEC §6、§16 阶段 6-7):HTTP/SSE、统一请求序列化与流事件映射、错误归一化、语义输出前退避重试、能力解析(产品配置覆盖 → 静态目录)、TokenCounter(Anthropic 精确计数端点;OpenAI/openai-compatible v0.1 用保守启发式)。

**Architecture:** `http`(reqwest 封装 + SSE 行解析)、`retry`(仅无语义输出时退避重试)、`sse`(ServerEvent 解析)、`openai` / `anthropic` / `openai_compatible` 各含 request 构造、响应→`ProviderEvent` 流映射、错误归一化;`catalog`(静态模型能力目录 + 产品覆盖)。所有适配器实现 `ModelProvider` + `TokenCounter`。测试用 wiremock 本地 mock HTTP/SSE(§14.2)。

**Tech Stack:** reqwest(json, stream)、tokio、futures、serde_json;dev: wiremock。不引入 tiktoken(OpenAI 计数 v0.1 用 chars/4 + 安全余量 Heuristic,规格 §10 允许降级;升级路径记录)。

**规格对照:** SPEC §6 全节、§14.2。

**执行方式:** 两个批次 + 合并评审。

---

## Task 1 (批次 A): http/sse/retry 基础设施

- `http.rs`:`ProviderHttpClient::new(base_url, default_headers)`;`post_sse(path, body, credentials, cancel) -> ProviderStream`:组装 headers(Bearer→`Authorization: Bearer`,credentials.headers 追加)、reqwest POST、非 2xx → 错误归一化(status + body 片段:401/403→Auth、429→RateLimit、413/上下文关键词→ContextOverflow、4xx→InvalidRequest、5xx→可重试 Server、网络→Network);2xx → `bytes_stream()` 交给 sse 解析器。
- `sse.rs`:增量 SSE 解析(`event:`/`data:`/空行分帧,多行 data 拼接,忽略注释/keepalive),输出 `ServerEvent { event: Option<String>, data: String }` 流;任意拆包/UTF-8 增量安全(测试用任意 chunk 切分)。
- `retry.rs`:`execute_with_retry(policy, attempt)`:DNS/连接/429/部分 5xx → 指数退避(基 500ms,×2,最多 4 次,总计 <8s),仅当 `attempt()` 返回"未产生语义输出"错误(stream 建立失败类);已产生 Delta 后不重试(由调用方保证——attempt 只覆盖到首个字节)。
- 测试:sse 拆包(单字节/多行 data/CRLF/注释)、错误归一化表、重试策略(429 重试成功、二次仍失败、Auth 不重试)。

## Task 2 (批次 A): OpenAI Responses

- `openai.rs`:`OpenAiProvider::new(api_base, http_client)`;`id()="openai"`。
- 请求序列化 `ModelRequest → POST /v1/responses`:system_prompt→`instructions`;messages:User/Assistant blocks → `input` items(Text→text;Image(input_image with url/base64 → v0.1 传 BinaryRef sha 占位?无 bytes——**v0.1 图片仅支持 data URL 已内联的场景,若无 bytes 则 InvalidRequest**,记录简化);ToolResults → `function_call_output`(每结果一项,call_id 对应);ToolCall block → assistant `function_call` item;tools → `[{type:"function", name, description, parameters}]`;reasoning→`reasoning: {effort}`;generation→max_output_tokens/temperature;provider_options 原样 merge 到顶层(冲突键拒绝→InvalidRequest)。
- SSE 事件映射:`response.created`→ResponseStarted;`response.output_text.delta`→TextDelta(block 序号按 output_item 索引);`response.output_item.added`(type function_call)→ToolCallStarted;`response.function_call_arguments.delta`→ToolCallArgumentsDelta;`response.completed`→UsageUpdated(input/output tokens)+ResponseCompleted(stop_reason: completed→Stop,长度→Length);`response.failed`/`error`→ProviderError 映射;`response.in_progress`/`output_item.done`/`output_text.done`/ping 类→忽略。
- `capabilities()`:查 catalog(见 Task 4)+ 产品覆盖注入(构造参数 `overrides`);未知模型 → InvalidRequest。
- `count_input()`:Heuristic = 系统提示 + 消息 JSON 序列化 + 工具 schema 的字符数/4,`safety_margin_tokens = input/8`(保守),source=Heuristic。
- 测试(wiremock):请求体结构断言(system/tools/reasoning/tool results 投影);SSE 文本流映射;工具调用流映射(delta 拼接);usage;错误体→归一化;取消(服务器挂起 → cancel → Cancelled)。

## Task 3 (批次 B): Anthropic Messages

- `anthropic.rs`:`AnthropicProvider::new(api_base, version_header)`;`id()="anthropic"`。
- 请求 `POST /v1/messages`:system_prompt→`system`;messages:User Text→user content;Assistant blocks→assistant content(Text/Thinking(带 signature→provider_state)/tool_use);ToolResults → **合并为下一条 user 消息**的 tool_result blocks(§6.3 连续结果投影);连续 user 消息合并(Anthropic 要求交替角色);tools → `[{name, description, input_schema}]`;reasoning→`thinking: {type:"enabled", budget_tokens}`(预算映射 Low=2048/Medium=10240/High=32768);generation→max_tokens(必填,默认 capabilities.max_output_tokens)/temperature;provider_options merge。
- headers:`x-api-key` 来自 credentials.bearer,prefers `anthropic-version`。
- SSE 映射:`message_start`→ResponseStarted(+usage input);`content_block_start`(text)→开 Text block(index);(thinking)→Reasoning;`content_block_start`(tool_use)→ToolCallStarted(id/name);`content_block_delta`(text_delta)→TextDelta;(thinking_delta)→ReasoningDelta;(input_json_delta)→ToolCallArgumentsDelta;(signature_delta)→存入 Reasoning provider_state(块关闭时);`content_block_stop`→内部;`message_delta`→stop_reason(end_turn→Stop/max_tokens→Length/tool_use→Stop)+usage(output);`message_stop`→ResponseCompleted;`ping`→忽略;`error`→映射。
- `capabilities()`:catalog + overrides;`count_input()`:POST /v1/messages/count_tokens(ExactProvider,margin 0);网络失败→降级 Heuristic(同 Task 2 公式)并 source=Heuristic(§10 降级梯允许)。
- 测试(wiremock):请求结构(system、tool_result 合并进 user、连续 user 合并、thinking 预算);SSE 文本/thinking+signature/tool_use 流;count_tokens 调用与降级;错误归一化。

## Task 4 (批次 B): OpenAI-compatible + catalog + 验证

- `openai_compatible.rs`:Chat Completions 风格(base_url 必配,provider id 仍 "openai-compatible" 由构造参数 `provider_id` 覆盖);请求:system→首条 system message;ToolResults→role:"tool" 消息(tool_call_id);ToolCall→assistant tool_calls;SSE `chat.completion.chunk`:delta.content→TextDelta;delta.tool_calls[i].function.arguments→ArgumentsDelta(block=i);finish_reason length→Length;usage chunk(带 stream_options include_usage)→UsageUpdated;[DONE]→流结束(缺 completed→EndedWithoutCompletion 由 assembler 兜底)。
- `catalog.rs`:`StaticCatalog`(内置:gpt-4o/gpt-4.1/o3/o4-mini、claude-3-7/claude-sonnet-4/claude-opus-4 等常见条目的 context/max_output/tools/images/reasoning)+ `ResolvedCapabilities::resolve(provider_id, model, overrides)`:覆盖 > 目录;未知且无覆盖 → InvalidRequest;`ModelCapabilitiesConfig` 可从产品 JSON 反序列化注入(Serde)。
- 验证:fmt/clippy/全测;§6 逐条自查(接口签名、provider_options 分区、能力解析优先级、凭据每次尝试解析、重试规则、错误归一化、Usage vs TokenMeasurement 区分);§14.2 契约测试对照清单。

## 已知简化

- OpenAI/openai-compatible 计数为 Heuristic(chars/4 + input/8 余量);升级 tiktoken 路径记录(catalog 或 config 声明 tokenizer 后切换 ExactLocal)
- 图片:无 blob 上传 API 前仅支持消息中已内联 data URL 的场景;BinaryRef 无 bytes 时报 InvalidRequest
- 能力远程发现(§6.2 第三级)v0.1 不实现,预留 catalog override 注入点
- anthropic thinking budget 映射为固定档位;signature 只回传不校验
