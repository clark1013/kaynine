//! OpenAI-compatible Chat Completions adapter (vLLM / llama.cpp / friends).
//!
//! The catalog ships no `openai-compatible` entries: every model served
//! through this provider must be declared via product capability overrides.

use async_trait::async_trait;
use futures::StreamExt;
use kaynine_core::error::ProviderError;
use kaynine_core::ids::{ModelId, ProviderId};
use kaynine_core::message::{ContentBlock, FinishReason, ToolResultPayload, Usage};
use kaynine_core::provider::{
    CredentialProvider, CredentialRequest, ModelCapabilities, ModelMessage, ModelProvider,
    ModelRequest, ProviderEvent, ProviderStream, ReasoningLevel, TokenCounter, TokenMeasurement,
    TokenMeasurementSource,
};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::anthropic::heuristic_tokens;
use crate::catalog::ModelCatalog;
use crate::http::ProviderHttpClient;
use crate::retry::{execute_with_retry, RetryPolicy};

#[derive(Debug)]
pub struct OpenAiCompatibleProvider {
    provider_id: String,
    http: ProviderHttpClient,
    catalog: ModelCatalog,
    overrides: Value,
}

impl OpenAiCompatibleProvider {
    pub fn new(provider_id: &str, api_base: &str, overrides: Value) -> Result<Self, ProviderError> {
        if !overrides.is_null() && !overrides.is_object() {
            return Err(ProviderError::InvalidRequest(
                "overrides must be an object mapping model name to capabilities".into(),
            ));
        }
        Ok(Self {
            provider_id: if provider_id.is_empty() {
                ProviderId::OPENAI_COMPATIBLE.to_string()
            } else {
                provider_id.to_string()
            },
            http: ProviderHttpClient::new(api_base)?,
            catalog: ModelCatalog::default_catalog(),
            overrides,
        })
    }

    fn resolve_capabilities(&self, model: &ModelId) -> Result<ModelCapabilities, ProviderError> {
        self.catalog
            .resolve(
                ProviderId::OPENAI_COMPATIBLE,
                model.as_ref(),
                &self.overrides,
            )
            .map_err(|_| {
                ProviderError::InvalidRequest(
                    "openai-compatible requires capability overrides for every model".into(),
                )
            })
    }

    /// Serialize a `ModelRequest` into a Chat Completions request body.
    pub fn serialize_request(&self, request: &ModelRequest) -> Result<Value, ProviderError> {
        let mut messages: Vec<Value> = Vec::new();
        if !request.system_prompt.is_empty() {
            messages.push(json!({"role": "system", "content": request.system_prompt}));
        }

        for message in &request.messages {
            match message {
                ModelMessage::User { blocks } => {
                    let text_only = blocks
                        .iter()
                        .map(|b| match b {
                            ContentBlock::Text { text } => Some(text.clone()),
                            ContentBlock::Image { .. } => None,
                            // Reasoning/ToolCall blocks never appear in user
                            // messages; skip defensively.
                            _ => None,
                        })
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| {
                            ProviderError::InvalidRequest(
                                "image content requires inline data URL support (v0.1 limitation)"
                                    .into(),
                            )
                        })?;
                    // Plain string content for text-only turns, block array
                    // otherwise.
                    let content = if text_only.len() == 1 {
                        Value::String(text_only.into_iter().next().expect("one"))
                    } else {
                        Value::Array(
                            text_only
                                .into_iter()
                                .map(|t| json!({"type": "text", "text": t}))
                                .collect(),
                        )
                    };
                    messages.push(json!({"role": "user", "content": content}));
                }
                ModelMessage::Assistant { blocks } => {
                    // Split into (optional) text message + (optional)
                    // tool_calls message, preserving both.
                    let text: Vec<&str> = blocks
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect();
                    let tool_calls: Vec<Value> = blocks
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::ToolCall {
                                id,
                                name,
                                arguments,
                            } => Some(json!({
                                "id": id.as_ref(),
                                "type": "function",
                                "function": {"name": name, "arguments": arguments.to_string()},
                            })),
                            _ => None,
                        })
                        .collect();
                    if !text.is_empty() || tool_calls.is_empty() {
                        messages.push(json!({
                            "role": "assistant",
                            "content": text.join("\n"),
                        }));
                    }
                    if !tool_calls.is_empty() {
                        let mut msg = json!({"role": "assistant", "tool_calls": tool_calls});
                        if !text.is_empty() {
                            msg["content"] = json!(text.join("\n"));
                        } else {
                            msg["content"] = Value::Null;
                        }
                        messages.push(msg);
                    }
                }
                ModelMessage::ToolResults { results } => {
                    for result in results {
                        messages.push(serialize_tool_result(result));
                    }
                }
                // Compaction checkpoint (SPEC §10): plain user text message.
                ModelMessage::Summary { text } => {
                    messages.push(json!({
                        "role": "user",
                        "content": format!("[对话摘要]\n{text}"),
                    }));
                }
            }
        }

        let mut body = json!({
            "model": request.model.as_ref(),
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": messages,
        });

        if !request.tools.is_empty() {
            body["tools"] = Value::Array(request.tools.iter().map(serialize_tool).collect());
        }

        if request.reasoning != ReasoningLevel::Off {
            let effort = match request.reasoning {
                ReasoningLevel::Low => "low",
                ReasoningLevel::Medium => "medium",
                ReasoningLevel::High => "high",
                ReasoningLevel::Off => unreachable!(),
            };
            body["reasoning_effort"] = json!(effort);
        }

        if let Some(max) = request.generation.max_output_tokens {
            body["max_tokens"] = json!(max);
        }
        if let Some(temp) = request.generation.temperature {
            body["temperature"] = json!(temp);
        }

        if let Some(opts) = request.provider_options.as_object() {
            for (k, v) in opts {
                if body.get(k).is_some() {
                    return Err(ProviderError::InvalidRequest(format!(
                        "provider option {k} conflicts with reserved field"
                    )));
                }
                body[k.as_str()] = v.clone();
            }
        }
        Ok(body)
    }
}

fn serialize_tool_result(result: &ToolResultPayload) -> Value {
    // No vendor-internal marker for is_error: error semantics are carried by
    // the plain text content and the surrounding conversation context.
    json!({
        "role": "tool",
        "tool_call_id": result.call_id.as_ref(),
        "content": result.text,
    })
}

fn serialize_tool(tool: &kaynine_core::tool::ToolSpec) -> Value {
    json!({
        "type": "function",
        "function": {
            "name": tool.name,
            "description": tool.description,
            "parameters": tool.parameters_schema,
        },
    })
}

/// Adapter state for chunked tool-call assembly and completion handling.
#[derive(Default)]
struct StreamState {
    /// Adapter-side block id allocator plus a map from (kind, wire index) to
    /// the allocated block id. Text deltas use wire "block 0" and tool_calls
    /// use a 0-based tool index, so the two namespaces collide; distinct
    /// sequential ids keep the core assembler happy (strictly increasing new
    /// blocks, no kind mismatches).
    next_block: u32,
    block_ids: std::collections::HashMap<(u8, u64), u32>,
    /// Chat Completions has no stream-start event; synthesize
    /// ResponseStarted on the first chunk so the core assembler sees it.
    started: bool,
    finish_reason: Option<String>,
    usage: Option<Usage>,
    flushed: bool,
}

/// Wire-index namespaces that must not collide.
const KIND_TEXT: u8 = 0;
const KIND_TOOL: u8 = 1;

impl StreamState {
    fn block_for(&mut self, kind: u8, wire_index: u64) -> u32 {
        *self.block_ids.entry((kind, wire_index)).or_insert_with(|| {
            let id = self.next_block;
            self.next_block += 1;
            id
        })
    }

    // Chat Completions sends the usage chunk AFTER the finish_reason chunk,
    // so ResponseCompleted must be held back until the stream actually ends
    // ([DONE] or EOF) — the core assembler rejects events after completion.
    fn take_flush(&mut self) -> Vec<ProviderEvent> {
        let mut events = Vec::new();
        if !self.flushed {
            self.flushed = true;
            if let Some(usage) = self.usage.take() {
                events.push(ProviderEvent::UsageUpdated(usage));
            }
            if let Some(reason) = self.finish_reason.take() {
                events.push(ProviderEvent::ResponseCompleted {
                    finish_reason: map_finish_reason(&reason),
                });
            }
        }
        events
    }
}

fn map_finish_reason(reason: &str) -> FinishReason {
    match reason {
        "length" => FinishReason::Length,
        "content_filter" => FinishReason::ContentFilter,
        _ => FinishReason::Stop,
    }
}

fn map_event(
    state: &mut StreamState,
    event: crate::sse::ServerEvent,
) -> Result<Vec<ProviderEvent>, ProviderError> {
    let data = event.data.trim();
    if data == "[DONE]" {
        return Ok(state.take_flush());
    }
    let Ok(chunk) = serde_json::from_str::<Value>(data) else {
        return Ok(Vec::new());
    };
    let mut events = Vec::new();
    if !state.started {
        state.started = true;
        events.push(ProviderEvent::ResponseStarted);
    }

    if let Some(err) = chunk.get("error") {
        let message = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("stream failed");
        let code = err.get("code").and_then(Value::as_str).unwrap_or("");
        return Err(match code {
            "rate_limit_exceeded" | "429" => ProviderError::RateLimit,
            "context_length_exceeded" => ProviderError::ContextOverflow,
            "invalid_api_key" | "invalid_api_key_error" => ProviderError::Auth,
            _ => ProviderError::Unknown(format!("stream error {code}: {message}")),
        });
    }

    if let Some(choices) = chunk.get("choices").and_then(Value::as_array) {
        if let Some(choice) = choices.first() {
            if let Some(delta) = choice.get("delta") {
                if let Some(content) = delta.get("content").and_then(Value::as_str) {
                    if !content.is_empty() {
                        events.push(ProviderEvent::TextDelta {
                            block: state.block_for(KIND_TEXT, 0),
                            text: content.to_string(),
                        });
                    }
                }
                if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                    for call in calls {
                        let index = call.get("index").and_then(Value::as_u64).unwrap_or(0);
                        if !state.block_ids.contains_key(&(KIND_TOOL, index)) {
                            let block = state.block_for(KIND_TOOL, index);
                            events.push(ProviderEvent::ToolCallStarted {
                                block,
                                id: call
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string(),
                                name: call
                                    .pointer("/function/name")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string(),
                            });
                        }
                        if let Some(args) =
                            call.pointer("/function/arguments").and_then(Value::as_str)
                        {
                            if !args.is_empty() {
                                events.push(ProviderEvent::ToolCallArgumentsDelta {
                                    block: state.block_for(KIND_TOOL, index),
                                    json: args.to_string(),
                                });
                            }
                        }
                    }
                }
            }
            if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
                state.finish_reason = Some(reason.to_string());
            }
        }
    }

    if let Some(usage) = chunk.get("usage").filter(|u| !u.is_null()) {
        let input = usage
            .get("prompt_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let output = usage
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        state.usage = Some(Usage {
            input_tokens: input,
            output_tokens: output,
            cached_input_tokens: None,
        });
    }

    Ok(events)
}

#[async_trait]
impl ModelProvider for OpenAiCompatibleProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from(self.provider_id.as_str())
    }

    async fn capabilities(
        &self,
        model: &ModelId,
        _credentials: &dyn CredentialProvider,
        _cancel: CancellationToken,
    ) -> Result<ModelCapabilities, ProviderError> {
        self.resolve_capabilities(model)
    }

    async fn stream(
        &self,
        request: ModelRequest,
        credentials: &dyn CredentialProvider,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        let body = self.serialize_request(&request)?;
        let credential_request = CredentialRequest {
            provider_id: self.id(),
            model: request.model.clone(),
        };
        let sse = execute_with_retry(&RetryPolicy::default(), &cancel, || {
            self.http.post_sse(
                "/chat/completions",
                &body,
                credentials,
                credential_request.clone(),
                cancel.clone(),
            )
        })
        .await?;

        let state = std::sync::Arc::new(std::sync::Mutex::new(StreamState::default()));
        let tail_state = state.clone();
        let stream = sse.flat_map(move |item| {
            let events: Vec<Result<ProviderEvent, ProviderError>> = {
                let mut state = state.lock().expect("stream state poisoned");
                match item.and_then(|event| map_event(&mut state, event)) {
                    Ok(events) => events.into_iter().map(Ok).collect(),
                    Err(e) => vec![Err(e)],
                }
            };
            futures::stream::iter(events)
        });
        // Servers that close without [DONE] still need the terminal flush.
        let stream = stream.chain(futures::stream::once(async move {
            let mut state = tail_state.lock().expect("stream state poisoned");
            futures::stream::iter(
                state
                    .take_flush()
                    .into_iter()
                    .map(Ok)
                    .collect::<Vec<Result<ProviderEvent, ProviderError>>>(),
            )
        }).flatten());
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl TokenCounter for OpenAiCompatibleProvider {
    async fn count_input(
        &self,
        request: &ModelRequest,
        _credentials: &dyn CredentialProvider,
        _cancel: CancellationToken,
    ) -> Result<TokenMeasurement, ProviderError> {
        let estimate = heuristic_tokens(request);
        Ok(TokenMeasurement {
            input_tokens: estimate,
            source: TokenMeasurementSource::Heuristic,
            safety_margin_tokens: estimate / 8,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaynine_core::ids::ToolCallId;
    use kaynine_core::provider::{Credentials, GenerationOptions};
    use kaynine_core::tool::{Concurrency, ToolSpec};
    use wiremock::matchers::{body_partial_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    struct StaticCreds {
        bearer: Option<String>,
    }

    #[async_trait]
    impl CredentialProvider for StaticCreds {
        async fn resolve(
            &self,
            _request: CredentialRequest,
        ) -> Result<Credentials, kaynine_core::error::CredentialError> {
            Ok(Credentials {
                bearer: self.bearer.clone(),
                headers: Vec::new(),
            })
        }
    }

    fn creds() -> StaticCreds {
        StaticCreds {
            bearer: Some("test-key".into()),
        }
    }

    fn sample_request() -> ModelRequest {
        ModelRequest {
            model: ModelId::from("llama-local"),
            system_prompt: "be terse".into(),
            messages: vec![
                ModelMessage::User {
                    blocks: vec![ContentBlock::Text {
                        text: "hello".into(),
                    }],
                },
                ModelMessage::Assistant {
                    blocks: vec![ContentBlock::ToolCall {
                        id: ToolCallId::from("call-1"),
                        name: "get_weather".into(),
                        arguments: json!({"city": "SF"}),
                    }],
                },
                ModelMessage::ToolResults {
                    results: vec![ToolResultPayload {
                        call_id: ToolCallId::from("call-1"),
                        is_error: false,
                        text: "sunny".into(),
                    }],
                },
            ],
            tools: vec![ToolSpec {
                name: "get_weather".into(),
                description: "weather lookup".into(),
                parameters_schema: json!({"type": "object"}),
                concurrency: Concurrency::Sequential,
            }],
            reasoning: ReasoningLevel::Medium,
            generation: GenerationOptions::default(),
            provider_options: Value::Null,
        }
    }

    fn overrides() -> Value {
        json!({"llama-local": {
            "context_tokens": 32000, "max_output_tokens": 4096,
            "supports_tools": true, "supports_images": false, "supports_reasoning": true
        }})
    }

    fn sse_response(frames: &[&str]) -> ResponseTemplate {
        let body = frames
            .iter()
            .map(|f| format!("data: {}\n\n", f))
            .collect::<String>();
        ResponseTemplate::new(200)
            .insert_header("content-type", "text/event-stream")
            .set_body_string(body)
    }

    async fn collect_stream(
        provider: &OpenAiCompatibleProvider,
        request: ModelRequest,
    ) -> Result<Vec<ProviderEvent>, ProviderError> {
        let stream = provider
            .stream(request, &creds(), CancellationToken::new())
            .await?;
        let mut events = Vec::new();
        futures::pin_mut!(stream);
        while let Some(item) = stream.next().await {
            events.push(item?);
        }
        Ok(events)
    }

    #[tokio::test]
    async fn compatible_request_body_structure() {
        let server = MockServer::start().await;
        let provider = OpenAiCompatibleProvider::new("", &server.uri(), overrides()).unwrap();
        let request = sample_request();

        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(header("authorization", "Bearer test-key"))
            .and(body_partial_json(json!({
                "model": "llama-local",
                "stream": true,
                "stream_options": {"include_usage": true},
                "reasoning_effort": "medium",
                "tools": [{"type": "function", "function": {"name": "get_weather"}}],
                "messages": [
                    {"role": "system", "content": "be terse"},
                    {"role": "user", "content": "hello"},
                    {"role": "assistant", "tool_calls": [
                        {"id": "call-1", "type": "function", "function": {"name": "get_weather", "arguments": "{\"city\":\"SF\"}"}}
                    ]},
                    {"role": "tool", "tool_call_id": "call-1", "content": "sunny"}
                ]
            })))
            .respond_with(sse_response(&[r#"{"choices":[{"delta":{"content":""}}]}"#]))
            .expect(1)
            .mount(&server)
            .await;

        let events = collect_stream(&provider, request).await.unwrap();
        // The empty delta carries no content; only the synthetic start.
        assert_eq!(events, vec![ProviderEvent::ResponseStarted]);
    }

    #[test]
    fn compatible_tool_result_no_vendor_fields() {
        let provider =
            OpenAiCompatibleProvider::new("", "http://127.0.0.1:1", overrides()).unwrap();
        let body = provider.serialize_request(&sample_request()).unwrap();
        // is_error is NOT serialized as a vendor-internal field.
        assert!(!body.to_string().contains("kaynine_is_error"));
        let tool_msg = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "tool")
            .unwrap();
        assert_eq!(tool_msg.as_object().unwrap().len(), 3); // role, tool_call_id, content
    }

    #[tokio::test]
    async fn compatible_text_stream() {
        let server = MockServer::start().await;
        let provider = OpenAiCompatibleProvider::new("my-llm", &server.uri(), overrides()).unwrap();
        let mut request = sample_request();
        request.tools = vec![];
        request.reasoning = ReasoningLevel::Off;
        request.messages = vec![ModelMessage::User {
            blocks: vec![ContentBlock::Text { text: "hi".into() }],
        }];

        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(sse_response(&[
                r#"{"choices":[{"delta":{"content":"Hel"}}]}"#,
                r#"{"choices":[{"delta":{"content":"lo"}}]}"#,
                r#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#,
                r#"{"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":2}}"#,
                "[DONE]",
            ]))
            .expect(1)
            .mount(&server)
            .await;

        let events = collect_stream(&provider, request).await.unwrap();
        let text: String = events
            .iter()
            .filter_map(|e| match e {
                ProviderEvent::TextDelta { text, .. } => Some(text.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "Hello");
        assert!(events.contains(&ProviderEvent::UsageUpdated(Usage {
            input_tokens: 7,
            output_tokens: 2,
            cached_input_tokens: None,
        })));
        // Completion emitted on the finish_reason chunk; the trailing usage
        // chunk lands after it.
        assert!(events.contains(&ProviderEvent::ResponseCompleted {
            finish_reason: FinishReason::Stop
        }));
    }

    #[tokio::test]
    async fn compatible_tool_call_delta_assembly() {
        let server = MockServer::start().await;
        let provider = OpenAiCompatibleProvider::new("", &server.uri(), overrides()).unwrap();
        let mut request = sample_request();
        request.tools = vec![];
        request.reasoning = ReasoningLevel::Off;

        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(sse_response(&[
                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call-9","function":{"name":"get_weather","arguments":""}}]}}]}"#,
                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]}}]}"#,
                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"SF\"}"}}]}}]}"#,
                r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
                "[DONE]",
            ]))
            .expect(1)
            .mount(&server)
            .await;

        let events = collect_stream(&provider, request).await.unwrap();
        assert!(events.contains(&ProviderEvent::ToolCallStarted {
            block: 0,
            id: "call-9".into(),
            name: "get_weather".into(),
        }));
        let args: String = events
            .iter()
            .filter_map(|e| match e {
                ProviderEvent::ToolCallArgumentsDelta { json, .. } => Some(json.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(args, "{\"city\":\"SF\"}");
        assert_eq!(
            events.last(),
            Some(&ProviderEvent::ResponseCompleted {
                finish_reason: FinishReason::Stop
            })
        );
    }

    #[tokio::test]
    async fn compatible_mixed_text_and_tool_stream_assembles() {
        // Text (wire "block 0") followed by tool_calls (wire index 0) collide
        // in the naive mapping; adapter-side block ids must keep them apart.
        let server = MockServer::start().await;
        let provider = OpenAiCompatibleProvider::new("", &server.uri(), overrides()).unwrap();
        let mut request = sample_request();
        request.tools = vec![];
        request.reasoning = ReasoningLevel::Off;

        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(sse_response(&[
                r#"{"choices":[{"delta":{"content":"Let me check"}}]}"#,
                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call-7","function":{"name":"get_weather","arguments":"{\"city\":"}}]}}]}"#,
                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"SF\"}"}}]}}]}"#,
                r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
                "[DONE]",
            ]))
            .mount(&server)
            .await;

        let events = collect_stream(&provider, request).await.unwrap();
        let mut assembler = kaynine_core::assembler::ResponseAssembler::new();
        for event in events {
            assembler.push(event).expect("assembly must succeed");
        }
        let assembled = assembler.finalize();
        let kaynine_core::assembler::Assembled::Complete {
            blocks,
            finish_reason,
            ..
        } = assembled
        else {
            panic!("expected Complete, got {assembled:?}");
        };
        assert_eq!(finish_reason, FinishReason::Stop);
        assert_eq!(blocks.len(), 2);
        assert!(matches!(&blocks[0], ContentBlock::Text { text } if text == "Let me check"));
        assert!(matches!(&blocks[1], ContentBlock::ToolCall { name, .. } if name == "get_weather"));
    }

    #[tokio::test]
    async fn compatible_finish_length_maps() {
        let server = MockServer::start().await;
        let provider = OpenAiCompatibleProvider::new("", &server.uri(), overrides()).unwrap();
        let mut request = sample_request();
        request.tools = vec![];
        request.reasoning = ReasoningLevel::Off;

        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(sse_response(&[
                r#"{"choices":[{"delta":{"content":"cut off"},"finish_reason":"length"}]}"#,
                "[DONE]",
            ]))
            .mount(&server)
            .await;

        let events = collect_stream(&provider, request).await.unwrap();
        assert_eq!(
            events.last(),
            Some(&ProviderEvent::ResponseCompleted {
                finish_reason: FinishReason::Length
            })
        );
    }

    #[tokio::test]
    async fn compatible_capabilities_require_overrides() {
        let provider =
            OpenAiCompatibleProvider::new("", "http://127.0.0.1:1", overrides()).unwrap();
        let caps = provider
            .capabilities(
                &ModelId::from("llama-local"),
                &creds(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(caps.context_tokens, 32_000);
        assert_eq!(provider.id(), ProviderId::from("openai-compatible"));

        // Custom provider id honoured.
        let provider =
            OpenAiCompatibleProvider::new("my-llm", "http://127.0.0.1:1", overrides()).unwrap();
        assert_eq!(provider.id(), ProviderId::from("my-llm"));

        // No overrides -> every model rejected.
        let provider =
            OpenAiCompatibleProvider::new("", "http://127.0.0.1:1", Value::Null).unwrap();
        let err = provider
            .capabilities(
                &ModelId::from("llama-local"),
                &creds(),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, ProviderError::InvalidRequest(m) if m.contains("requires capability overrides"))
        );
    }

    #[tokio::test]
    async fn compatible_count_input_heuristic() {
        let provider =
            OpenAiCompatibleProvider::new("", "http://127.0.0.1:1", overrides()).unwrap();
        let m = provider
            .count_input(&sample_request(), &creds(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(m.source, TokenMeasurementSource::Heuristic);
        assert_eq!(m.safety_margin_tokens, m.input_tokens / 8);
        assert!(m.input_tokens > 0);
    }

    #[tokio::test]
    async fn compatible_provider_options_conflict_rejected() {
        let provider =
            OpenAiCompatibleProvider::new("", "http://127.0.0.1:1", overrides()).unwrap();
        let mut request = sample_request();
        request.provider_options = json!({"model": "other"});
        let err = provider
            .stream(request, &creds(), CancellationToken::new())
            .await
            .err()
            .unwrap();
        assert!(matches!(err, ProviderError::InvalidRequest(_)));
    }

    #[test]
    fn openai_compatible_summary_projects_as_user_text_message() {
        let provider =
            OpenAiCompatibleProvider::new("test", "http://127.0.0.1:1", overrides()).unwrap();
        let mut request = sample_request();
        request.messages = vec![
            ModelMessage::Summary {
                text: "之前的对话".into(),
            },
            ModelMessage::User {
                blocks: vec![ContentBlock::Text {
                    text: "继续".into(),
                }],
            },
        ];
        let body = provider.serialize_request(&request).unwrap();
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3); // system + summary + user
        assert_eq!(messages[1]["role"], "user");
        assert_eq!(messages[1]["content"], "[对话摘要]\n之前的对话");
        assert_eq!(messages[2]["content"], "继续");
    }
}
