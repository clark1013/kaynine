//! OpenAI Responses API adapter.

use async_trait::async_trait;
use futures::StreamExt;
use kaynine_core::error::ProviderError;
use kaynine_core::ids::{ModelId, ProviderId};
use kaynine_core::message::{FinishReason, Usage};
use kaynine_core::provider::{
    CredentialProvider, CredentialRequest, ModelCapabilities, ModelMessage, ModelProvider,
    ModelRequest, ProviderEvent, ProviderStream, ReasoningLevel, TokenCounter, TokenMeasurement,
    TokenMeasurementSource,
};
use kaynine_core::tool::ToolSpec;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::http::ProviderHttpClient;
use crate::retry::{execute_with_retry, RetryPolicy};

#[derive(Debug)]
pub struct OpenAiProvider {
    http: ProviderHttpClient,
    overrides: Value,
}

/// Minimal capability catalog; batch B extracts this into `catalog.rs`.
fn builtin_capabilities(model: &str) -> Option<ModelCapabilities> {
    let caps = match model {
        "gpt-4o" => (128_000u32, 16_384u32, true, true, false),
        "gpt-4.1" | "gpt-4.1-mini" | "gpt-4.1-nano" => (1_000_000, 32_768, true, true, false),
        "o3" | "o4-mini" => (200_000, 100_000, true, true, true),
        "gpt-5" | "gpt-5-mini" => (400_000, 128_000, true, true, true),
        _ => return None,
    };
    Some(ModelCapabilities {
        context_tokens: caps.0,
        max_output_tokens: caps.1,
        supports_tools: caps.2,
        supports_images: caps.3,
        supports_reasoning: caps.4,
    })
}

fn caps_from_value(v: &Value) -> Option<ModelCapabilities> {
    Some(ModelCapabilities {
        context_tokens: v.get("context_tokens")?.as_u64()? as u32,
        max_output_tokens: v.get("max_output_tokens")?.as_u64()? as u32,
        supports_tools: v.get("supports_tools")?.as_bool()?,
        supports_images: v.get("supports_images")?.as_bool()?,
        supports_reasoning: v.get("supports_reasoning")?.as_bool()?,
    })
}

impl OpenAiProvider {
    pub fn new(api_base: &str) -> Result<Self, ProviderError> {
        Ok(Self {
            http: ProviderHttpClient::new(api_base)?,
            overrides: Value::Null,
        })
    }

    pub fn with_overrides(api_base: &str, overrides: Value) -> Result<Self, ProviderError> {
        if !overrides.is_null() && !overrides.is_object() {
            return Err(ProviderError::InvalidRequest(
                "overrides must be an object mapping model name to capabilities".into(),
            ));
        }
        Ok(Self {
            http: ProviderHttpClient::new(api_base)?,
            overrides,
        })
    }

    fn resolve_capabilities(&self, model: &ModelId) -> Result<ModelCapabilities, ProviderError> {
        if let Some(o) = self.overrides.get(model.as_ref()) {
            return caps_from_value(o).ok_or_else(|| {
                ProviderError::InvalidRequest(format!(
                    "invalid capability override for model {}",
                    model
                ))
            });
        }
        builtin_capabilities(model.as_ref()).ok_or_else(|| {
            ProviderError::InvalidRequest(format!(
                "unknown model {model}, provide capability overrides"
            ))
        })
    }

    /// Serialize a `ModelRequest` into a Responses API request body.
    pub fn serialize_request(&self, request: &ModelRequest) -> Result<Value, ProviderError> {
        let mut input: Vec<Value> = Vec::new();
        for message in &request.messages {
            match message {
                ModelMessage::User { blocks } => {
                    for block in blocks {
                        match block {
                            kaynine_core::message::ContentBlock::Text { text } => {
                                input.push(json!({
                                    "type": "message",
                                    "role": "user",
                                    "content": [{"type": "input_text", "text": text}],
                                }));
                            }
                            kaynine_core::message::ContentBlock::Image { .. } => {
                                return Err(ProviderError::InvalidRequest(
                                    "image content requires inline data URL support (v0.1 limitation)"
                                        .into(),
                                ));
                            }
                            _ => {}
                        }
                    }
                }
                ModelMessage::Assistant { blocks } => {
                    for block in blocks {
                        match block {
                            kaynine_core::message::ContentBlock::Text { text } => {
                                input.push(json!({
                                    "type": "message",
                                    "role": "assistant",
                                    "content": [{"type": "output_text", "text": text}],
                                }));
                            }
                            kaynine_core::message::ContentBlock::ToolCall {
                                id,
                                name,
                                arguments,
                            } => {
                                input.push(json!({
                                    "type": "function_call",
                                    "call_id": id.as_ref(),
                                    "name": name,
                                    "arguments": arguments.to_string(),
                                }));
                            }
                            _ => {}
                        }
                    }
                }
                ModelMessage::ToolResults { results } => {
                    for result in results {
                        input.push(json!({
                            "type": "function_call_output",
                            "call_id": result.call_id.as_ref(),
                            "output": result.text,
                        }));
                    }
                }
            }
        }

        let mut body = json!({
            "model": request.model.as_ref(),
            "instructions": request.system_prompt,
            "stream": true,
            "input": input,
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
            body["reasoning"] = json!({ "effort": effort });
        }

        if let Some(max) = request.generation.max_output_tokens {
            body["max_output_tokens"] = json!(max);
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

fn serialize_tool(tool: &ToolSpec) -> Value {
    json!({
        "type": "function",
        "name": tool.name,
        "description": tool.description,
        "parameters": tool.parameters_schema,
        "strict": false,
    })
}

#[async_trait]
impl ModelProvider for OpenAiProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from(ProviderId::OPENAI)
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
                "/v1/responses",
                &body,
                credentials,
                credential_request.clone(),
                cancel.clone(),
            )
        })
        .await?;
        Ok(Box::pin(sse.map(map_event).flat_map(|item| {
            let events: Vec<Result<ProviderEvent, ProviderError>> = match item {
                Ok(events) => events.into_iter().map(Ok).collect(),
                Err(e) => vec![Err(e)],
            };
            futures::stream::iter(events)
        })))
    }
}

/// Translate an SSE frame into zero or more provider events (non-JSON frames
/// and known-ignorable types produce nothing).
fn map_event(
    event: Result<crate::sse::ServerEvent, ProviderError>,
) -> Result<Vec<ProviderEvent>, ProviderError> {
    let event = event?;
    let Ok(data) = serde_json::from_str::<Value>(&event.data) else {
        return Ok(Vec::new());
    };
    let ty = data.get("type").and_then(Value::as_str).unwrap_or("");
    let output_index = data
        .get("output_index")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u32;
    match ty {
        "response.created" => Ok(vec![ProviderEvent::ResponseStarted]),
        "response.output_item.added" => {
            let item = data.get("item").cloned().unwrap_or(Value::Null);
            if item.get("type").and_then(Value::as_str) == Some("function_call") {
                Ok(vec![ProviderEvent::ToolCallStarted {
                    block: output_index,
                    id: item
                        .get("call_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    name: item
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                }])
            } else {
                Ok(Vec::new())
            }
        }
        "response.output_text.delta" => Ok(vec![ProviderEvent::TextDelta {
            block: output_index,
            text: data
                .get("delta")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
        }]),
        "response.function_call_arguments.delta" => {
            Ok(vec![ProviderEvent::ToolCallArgumentsDelta {
                block: output_index,
                json: data
                    .get("delta")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
            }])
        }
        "response.completed" => {
            let response = data.get("response").cloned().unwrap_or(Value::Null);
            let usage = response.get("usage").cloned().unwrap_or(Value::Null);
            let input_tokens = usage
                .get("input_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let output_tokens = usage
                .get("output_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let cached = usage
                .get("input_tokens_details")
                .and_then(|d| d.get("cached_tokens"))
                .and_then(Value::as_u64);
            let finish_reason = if response
                .get("incomplete_details")
                .and_then(|d| d.get("reason"))
                .and_then(Value::as_str)
                == Some("max_output_tokens")
            {
                FinishReason::Length
            } else {
                FinishReason::Stop
            };
            Ok(vec![
                ProviderEvent::UsageUpdated(Usage {
                    input_tokens,
                    output_tokens,
                    cached_input_tokens: cached,
                }),
                ProviderEvent::ResponseCompleted { finish_reason },
            ])
        }
        "response.failed" | "error" => {
            let err = data
                .pointer("/response/error")
                .or_else(|| data.get("error"))
                .cloned()
                .unwrap_or(Value::Null);
            let code = err.get("code").and_then(Value::as_str).unwrap_or("");
            let message = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("stream failed");
            Err(normalize_stream_error(code, message))
        }
        // Known-but-uninteresting and unknown types are ignored (forward compat).
        _ => Ok(Vec::new()),
    }
}

fn normalize_stream_error(code: &str, message: &str) -> ProviderError {
    match code {
        "rate_limit_exceeded" => ProviderError::RateLimit,
        "context_length_exceeded" => ProviderError::ContextOverflow,
        "invalid_api_key" | "authentication_error" => ProviderError::Auth,
        _ => ProviderError::Unknown(format!("stream error {code}: {message}")),
    }
}

#[async_trait]
impl TokenCounter for OpenAiProvider {
    async fn count_input(
        &self,
        request: &ModelRequest,
        _credentials: &dyn CredentialProvider,
        _cancel: CancellationToken,
    ) -> Result<TokenMeasurement, ProviderError> {
        let body = self.serialize_request(request)?;
        let chars = request.system_prompt.chars().count() as u64
            + body["input"].to_string().chars().count() as u64
            + body
                .get("tools")
                .map(|t| t.to_string().chars().count() as u64)
                .unwrap_or(0);
        let estimate = chars / 4;
        Ok(TokenMeasurement {
            input_tokens: estimate,
            source: TokenMeasurementSource::Heuristic,
            safety_margin_tokens: estimate / 8,
        })
    }
}

#[cfg(test)]
mod tests;
