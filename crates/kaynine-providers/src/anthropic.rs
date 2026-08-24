//! Anthropic Messages API adapter.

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
use kaynine_core::tool::ToolSpec;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::catalog::ModelCatalog;
use crate::http::ProviderHttpClient;
use crate::retry::{execute_with_retry, RetryPolicy};

const ANTHROPIC_VERSION: &str = "2023-06-01";
/// max_tokens is required by the Messages API; the provider cannot consult
/// resolved capabilities at serialization time, so use a safe default.
const DEFAULT_MAX_TOKENS: u64 = 8192;

#[derive(Debug)]
pub struct AnthropicProvider {
    http: ProviderHttpClient,
    catalog: ModelCatalog,
    overrides: Value,
}

impl AnthropicProvider {
    pub fn new(api_base: &str) -> Result<Self, ProviderError> {
        Self::with_overrides(api_base, Value::Null)
    }

    pub fn with_overrides(api_base: &str, overrides: Value) -> Result<Self, ProviderError> {
        if !overrides.is_null() && !overrides.is_object() {
            return Err(ProviderError::InvalidRequest(
                "overrides must be an object mapping model name to capabilities".into(),
            ));
        }
        let http = ProviderHttpClient::new_with_header(
            api_base,
            "x-api-key",
            vec![(
                "anthropic-version".to_string(),
                ANTHROPIC_VERSION.to_string(),
            )],
        )?;
        Ok(Self {
            http,
            catalog: ModelCatalog::default_catalog(),
            overrides,
        })
    }

    fn resolve_capabilities(&self, model: &ModelId) -> Result<ModelCapabilities, ProviderError> {
        self.catalog
            .resolve(ProviderId::ANTHROPIC, model.as_ref(), &self.overrides)
    }

    /// Serialize a `ModelRequest` into a Messages API request body.
    pub fn serialize_request(&self, request: &ModelRequest) -> Result<Value, ProviderError> {
        // Accumulated (role, content blocks) pairs; consecutive messages of
        // the same role (user-user from steer injection, or tool results
        // following a user turn) are merged to satisfy Anthropic's role
        // alternation requirement.
        let mut messages: Vec<(&str, Vec<Value>)> = Vec::new();

        let mut push = |role: &'static str, blocks: Vec<Value>| match messages.last_mut() {
            Some((last_role, last_blocks)) if *last_role == role => {
                last_blocks.extend(blocks);
            }
            _ => messages.push((role, blocks)),
        };

        for message in &request.messages {
            match message {
                ModelMessage::User { blocks } => {
                    let mut out = Vec::new();
                    for block in blocks {
                        match block {
                            ContentBlock::Text { text } => {
                                out.push(json!({"type": "text", "text": text}));
                            }
                            ContentBlock::Image { .. } => {
                                return Err(ProviderError::InvalidRequest(
                                    "image content requires inline data URL support (v0.1 limitation)"
                                        .into(),
                                ));
                            }
                            _ => {}
                        }
                    }
                    push("user", out);
                }
                ModelMessage::Assistant { blocks } => {
                    let mut out = Vec::new();
                    for block in blocks {
                        match block {
                            ContentBlock::Text { text } => {
                                out.push(json!({"type": "text", "text": text}));
                            }
                            ContentBlock::Reasoning {
                                text,
                                provider_state,
                            } => {
                                let signature = provider_state
                                    .as_ref()
                                    .and_then(|s| s.get("signature"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("");
                                out.push(json!({
                                    "type": "thinking",
                                    "thinking": text,
                                    "signature": signature,
                                }));
                            }
                            ContentBlock::ToolCall {
                                id,
                                name,
                                arguments,
                            } => {
                                out.push(json!({
                                    "type": "tool_use",
                                    "id": id.as_ref(),
                                    "name": name,
                                    "input": arguments,
                                }));
                            }
                            _ => {}
                        }
                    }
                    push("assistant", out);
                }
                // Consecutive tool results project into ONE user message
                // (spec §6.3 连续结果投影).
                ModelMessage::ToolResults { results } => {
                    let out = results
                        .iter()
                        .map(serialize_tool_result)
                        .collect::<Vec<_>>();
                    push("user", out);
                }
                // Compaction checkpoint (SPEC §10): carried as a user text
                // message; the merger above folds it into an adjacent user
                // turn when one exists.
                ModelMessage::Summary { text } => {
                    push(
                        "user",
                        vec![json!({"type": "text", "text": format!("[对话摘要]\n{text}")})],
                    );
                }
            }
        }

        let mut body = json!({
            "model": request.model.as_ref(),
            "stream": true,
            "max_tokens": request.generation.max_output_tokens.unwrap_or(DEFAULT_MAX_TOKENS),
            "messages": messages
                .into_iter()
                .map(|(role, blocks)| json!({"role": role, "content": blocks}))
                .collect::<Vec<_>>(),
        });
        if !request.system_prompt.is_empty() {
            body["system"] = json!(request.system_prompt);
        }

        if !request.tools.is_empty() {
            body["tools"] = Value::Array(request.tools.iter().map(serialize_tool).collect());
        }

        let mut max_tokens = request
            .generation
            .max_output_tokens
            .unwrap_or(DEFAULT_MAX_TOKENS);

        if request.reasoning != ReasoningLevel::Off {
            let budget = match request.reasoning {
                ReasoningLevel::Low => 2048u64,
                ReasoningLevel::Medium => 10_240,
                ReasoningLevel::High => 32_768,
                ReasoningLevel::Off => unreachable!(),
            };
            // The Messages API requires budget_tokens >= 1024 and
            // budget_tokens < max_tokens. When the requested budget does not
            // fit under max_tokens, raise max_tokens rather than shrink the
            // budget (reasoning intent is preserved).
            if budget >= max_tokens {
                max_tokens = budget + 1024;
            }
            body["max_tokens"] = json!(max_tokens);
            body["thinking"] = json!({"type": "enabled", "budget_tokens": budget});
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
    let mut block = json!({
        "type": "tool_result",
        "tool_use_id": result.call_id.as_ref(),
        "content": result.text,
    });
    if result.is_error {
        block["is_error"] = json!(true);
    }
    block
}

fn serialize_tool(tool: &ToolSpec) -> Value {
    json!({
        "name": tool.name,
        "description": tool.description,
        "input_schema": tool.parameters_schema,
    })
}

/// Adapter state carried across the SSE stream.
#[derive(Default)]
struct StreamState {
    /// Stop reason from the last `message_delta`; consumed by `message_stop`.
    stop_reason: Option<String>,
    /// Input tokens reported by `message_start`; `message_delta` carries only
    /// output tokens, so the final UsageUpdated must replay them.
    input_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
}

fn map_stop_reason(reason: &str) -> FinishReason {
    match reason {
        "max_tokens" => FinishReason::Length,
        "refusal" => FinishReason::ContentFilter,
        // end_turn, tool_use, stop_sequence, unknown → Stop.
        _ => FinishReason::Stop,
    }
}

fn map_event(
    state: &mut StreamState,
    event: crate::sse::ServerEvent,
) -> Result<Vec<ProviderEvent>, ProviderError> {
    let Ok(data) = serde_json::from_str::<Value>(&event.data) else {
        return Ok(Vec::new());
    };
    let ty = data.get("type").and_then(Value::as_str).unwrap_or("");
    let index = data.get("index").and_then(Value::as_u64).unwrap_or(0) as u32;
    match ty {
        "message_start" => {
            let mut events = vec![ProviderEvent::ResponseStarted];
            if let Some(input) = data
                .pointer("/message/usage/input_tokens")
                .and_then(Value::as_u64)
            {
                state.input_tokens = Some(input);
                state.cached_input_tokens = data
                    .pointer("/message/usage/cache_read_input_tokens")
                    .and_then(Value::as_u64);
                events.push(ProviderEvent::UsageUpdated(Usage {
                    input_tokens: input,
                    output_tokens: 0,
                    cached_input_tokens: state.cached_input_tokens,
                }));
            }
            Ok(events)
        }
        "content_block_start" => {
            let block = data.get("content_block").cloned().unwrap_or(Value::Null);
            match block.get("type").and_then(Value::as_str).unwrap_or("") {
                "thinking" => Ok(Vec::new()),
                "tool_use" => Ok(vec![ProviderEvent::ToolCallStarted {
                    block: index,
                    id: block
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    name: block
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                }]),
                // "text" and unknown block types: deltas carry the content.
                _ => Ok(Vec::new()),
            }
        }
        "content_block_delta" => {
            let delta = data.get("delta").cloned().unwrap_or(Value::Null);
            match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                "text_delta" => Ok(vec![ProviderEvent::TextDelta {
                    block: index,
                    text: delta
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                }]),
                "thinking_delta" => Ok(vec![ProviderEvent::ReasoningDelta {
                    block: index,
                    text: delta
                        .get("thinking")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                }]),
                "input_json_delta" => Ok(vec![ProviderEvent::ToolCallArgumentsDelta {
                    block: index,
                    json: delta
                        .get("partial_json")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                }]),
                // v0.1 simplification: thinking signatures are echo-only
                // (plan: "signature 只回传不校验"); the ProviderEvent
                // vocabulary has no way to carry them into the assembled
                // ContentBlock, so signature_delta is dropped.
                "signature_delta" => Ok(Vec::new()),
                _ => Ok(Vec::new()),
            }
        }
        "content_block_stop" | "ping" => Ok(Vec::new()),
        "message_delta" => {
            if let Some(reason) = data.pointer("/delta/stop_reason").and_then(Value::as_str) {
                state.stop_reason = Some(reason.to_string());
            }
            if let Some(output) = data.pointer("/usage/output_tokens").and_then(Value::as_u64) {
                return Ok(vec![ProviderEvent::UsageUpdated(Usage {
                    input_tokens: state.input_tokens.unwrap_or(0),
                    output_tokens: output,
                    cached_input_tokens: state.cached_input_tokens,
                })]);
            }
            Ok(Vec::new())
        }
        "message_stop" => Ok(vec![ProviderEvent::ResponseCompleted {
            finish_reason: map_stop_reason(state.stop_reason.as_deref().unwrap_or("end_turn")),
        }]),
        "error" => {
            let err = data.get("error").cloned().unwrap_or(Value::Null);
            let message = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("stream failed");
            match err.get("type").and_then(Value::as_str).unwrap_or("") {
                "rate_limit_error" => Err(ProviderError::RateLimit),
                "invalid_request_error"
                    if message.contains("context length")
                        || message.contains("maximum context") =>
                {
                    Err(ProviderError::ContextOverflow)
                }
                "authentication_error" | "permission_error" => Err(ProviderError::Auth),
                other => Err(ProviderError::Unknown(format!(
                    "stream error {other}: {message}"
                ))),
            }
        }
        _ => Ok(Vec::new()),
    }
}

#[async_trait]
impl ModelProvider for AnthropicProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from(ProviderId::ANTHROPIC)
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
                "/v1/messages",
                &body,
                credentials,
                credential_request.clone(),
                cancel.clone(),
            )
        })
        .await?;

        let state = std::sync::Arc::new(std::sync::Mutex::new(StreamState::default()));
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
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl TokenCounter for AnthropicProvider {
    /// Exact token counting via /v1/messages/count_tokens; falls back to the
    /// chars/4 heuristic on network/HTTP failure (spec §10 degradation ladder).
    async fn count_input(
        &self,
        request: &ModelRequest,
        credentials: &dyn CredentialProvider,
        cancel: CancellationToken,
    ) -> Result<TokenMeasurement, ProviderError> {
        let mut body = self.serialize_request(request)?;
        for key in ["stream", "max_tokens", "temperature"] {
            body.as_object_mut().map(|o| o.remove(key));
        }
        let credential_request = CredentialRequest {
            provider_id: self.id(),
            model: request.model.clone(),
        };
        match self
            .http
            .post_json(
                "/v1/messages/count_tokens",
                &body,
                credentials,
                credential_request,
                cancel,
            )
            .await
        {
            Ok(response) => {
                let tokens = response
                    .get("input_tokens")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| {
                        ProviderError::Network("count_tokens response missing input_tokens".into())
                    })?;
                Ok(TokenMeasurement {
                    input_tokens: tokens,
                    source: TokenMeasurementSource::ExactProvider,
                    safety_margin_tokens: 0,
                })
            }
            Err(e) if is_count_tokens_fallback(&e) => {
                let estimate = heuristic_tokens(request);
                Ok(TokenMeasurement {
                    input_tokens: estimate,
                    source: TokenMeasurementSource::Heuristic,
                    safety_margin_tokens: estimate / 8,
                })
            }
            Err(e) => Err(e),
        }
    }
}

/// Only transient failures (network, rate limit, 5xx server errors) fall back
/// to the heuristic; cancellation and auth failures must propagate.
fn is_count_tokens_fallback(error: &ProviderError) -> bool {
    match error {
        ProviderError::Network(_) | ProviderError::RateLimit => true,
        // 5xx responses normalize to Unknown("server error {status}: ...").
        ProviderError::Unknown(msg) => msg.starts_with("server error"),
        _ => false,
    }
}

/// chars/4 heuristic shared with the openai-compatible provider.
pub(crate) fn heuristic_tokens(request: &ModelRequest) -> u64 {
    let messages: String = serde_json::to_string(&request.messages).unwrap_or_default();
    let tools: String = serde_json::to_string(&request.tools).unwrap_or_default();
    let chars = request.system_prompt.chars().count() as u64
        + messages.chars().count() as u64
        + tools.chars().count() as u64;
    chars / 4
}

#[cfg(test)]
mod tests;
