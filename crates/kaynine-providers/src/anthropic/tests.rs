use super::*;
use futures::StreamExt;
use kaynine_core::ids::ToolCallId;
use kaynine_core::provider::{Credentials, GenerationOptions, ReasoningLevel};
use kaynine_core::tool::Concurrency;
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
        model: ModelId::from("claude-sonnet-4-5"),
        system_prompt: "be helpful".into(),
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
                results: vec![
                    ToolResultPayload {
                        call_id: ToolCallId::from("call-1"),
                        is_error: false,
                        text: "sunny".into(),
                    },
                    ToolResultPayload {
                        call_id: ToolCallId::from("call-2"),
                        is_error: true,
                        text: "boom".into(),
                    },
                ],
            },
        ],
        tools: vec![ToolSpec {
            name: "get_weather".into(),
            description: "weather lookup".into(),
            parameters_schema: json!({"type": "object"}),
            concurrency: Concurrency::Sequential,
        }],
        reasoning: ReasoningLevel::High,
        generation: GenerationOptions::default(),
        provider_options: json!({"anthropic_beta": "tools-2024"}),
    }
}

fn sse_response(frames: &[Value]) -> ResponseTemplate {
    let body = frames
        .iter()
        .map(|f| format!("data: {}\n\n", f))
        .collect::<String>();
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_string(body)
}

async fn collect_stream(
    provider: &AnthropicProvider,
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
async fn anthropic_request_body_structure() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let request = sample_request();

    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("x-api-key", "test-key"))
        .and(header("anthropic-version", "2023-06-01"))
        .and(body_partial_json(json!({
            "model": "claude-sonnet-4-5",
            "system": "be helpful",
            "stream": true,
            "max_tokens": 33792,
            "thinking": {"type": "enabled", "budget_tokens": 32768},
            "anthropic_beta": "tools-2024",
            "tools": [{"name": "get_weather", "input_schema": {"type": "object"}}],
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "call-1", "name": "get_weather", "input": {"city": "SF"}}
                ]},
                // Both tool results merged into ONE user message, is_error set.
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "call-1", "content": "sunny"},
                    {"type": "tool_result", "tool_use_id": "call-2", "content": "boom", "is_error": true}
                ]}
            ]
        })))
        .respond_with(sse_response(&[json!({"type": "message_start"})]))
        .expect(1)
        .mount(&server)
        .await;

    let events = collect_stream(&provider, request).await.unwrap();
    assert!(events.contains(&ProviderEvent::ResponseStarted));
}

#[tokio::test]
async fn anthropic_thinking_budget_raises_max_tokens() {
    let provider = AnthropicProvider::new("http://127.0.0.1:1").unwrap();
    // Default max (8192) + High reasoning (budget 32768): the budget cannot
    // fit under max_tokens, so max is raised to budget + 1024 rather than
    // shrinking the budget.
    let body = provider.serialize_request(&sample_request()).unwrap();
    assert_eq!(body["max_tokens"], json!(33_792));
    assert_eq!(body["thinking"]["budget_tokens"], json!(32_768));

    // Budget already fits: max_tokens untouched.
    let mut request = sample_request();
    request.generation.max_output_tokens = Some(64_000);
    let body = provider.serialize_request(&request).unwrap();
    assert_eq!(body["max_tokens"], json!(64_000));
    assert_eq!(body["thinking"]["budget_tokens"], json!(32_768));

    // Explicit small max below the budget: raised to budget + 1024.
    let mut request = sample_request();
    request.generation.max_output_tokens = Some(1_024);
    request.reasoning = ReasoningLevel::Low;
    let body = provider.serialize_request(&request).unwrap();
    assert_eq!(body["max_tokens"], json!(2_048 + 1_024));
    assert_eq!(body["thinking"]["budget_tokens"], json!(2_048));
}

#[tokio::test]
async fn anthropic_consecutive_user_messages_merged() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;
    request.tools = vec![];
    request.system_prompt = String::new();
    // Two adjacent user messages (steer injection shape) must merge into one.
    request.messages = vec![
        ModelMessage::User {
            blocks: vec![ContentBlock::Text {
                text: "first".into(),
            }],
        },
        ModelMessage::User {
            blocks: vec![ContentBlock::Text {
                text: "second".into(),
            }],
        },
    ];

    let body = provider.serialize_request(&request).unwrap();
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[0]["content"].as_array().unwrap().len(), 2);
    assert!(body.get("system").is_none());
    assert!(body.get("thinking").is_none());
}

#[tokio::test]
async fn anthropic_assistant_thinking_roundtrip() {
    let provider = AnthropicProvider::new("http://127.0.0.1:1").unwrap();
    let mut request = sample_request();
    request.messages = vec![ModelMessage::Assistant {
        blocks: vec![ContentBlock::Reasoning {
            text: "ponder".into(),
            provider_state: Some(json!({"signature": "sig-1"})),
        }],
    }];
    let body = provider.serialize_request(&request).unwrap();
    let block = &body["messages"][0]["content"][0];
    assert_eq!(block["type"], "thinking");
    assert_eq!(block["thinking"], "ponder");
    assert_eq!(block["signature"], "sig-1");
}

#[tokio::test]
async fn anthropic_text_stream_mapping() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;
    request.tools = vec![];

    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(sse_response(&[
            json!({"type": "message_start", "message": {"usage": {"input_tokens": 12}}}),
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hel"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "lo"}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 4}}),
            json!({"type": "message_stop"}),
        ]))
        .expect(1)
        .mount(&server)
        .await;

    let events = collect_stream(&provider, request).await.unwrap();
    assert_eq!(events.first(), Some(&ProviderEvent::ResponseStarted));
    assert!(events.contains(&ProviderEvent::UsageUpdated(Usage {
        input_tokens: 12,
        output_tokens: 0,
        cached_input_tokens: None,
    })));
    let text: String = events
        .iter()
        .filter_map(|e| match e {
            ProviderEvent::TextDelta { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "Hello");
    assert!(events.contains(&ProviderEvent::UsageUpdated(Usage {
        // message_delta carries only output tokens; the input count seen at
        // message_start must be preserved.
        input_tokens: 12,
        output_tokens: 4,
        cached_input_tokens: None,
    })));
    assert_eq!(
        events.last(),
        Some(&ProviderEvent::ResponseCompleted {
            finish_reason: FinishReason::Stop
        })
    );
}

#[tokio::test]
async fn anthropic_thinking_and_tool_use_stream() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;
    request.tools = vec![];

    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(sse_response(&[
            json!({"type": "message_start", "message": {"usage": {"input_tokens": 3}}}),
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "hmm"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig"}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "content_block_start", "index": 1, "content_block": {"type": "tool_use", "id": "toolu_1", "name": "get_weather"}}),
            json!({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": "{\"city\":"}}),
            json!({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": "\"SF\"}"}}),
            json!({"type": "content_block_stop", "index": 1}),
            json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 9}}),
            json!({"type": "message_stop"}),
        ]))
        .expect(1)
        .mount(&server)
        .await;

    let events = collect_stream(&provider, request).await.unwrap();
    let reasoning: String = events
        .iter()
        .filter_map(|e| match e {
            ProviderEvent::ReasoningDelta { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(reasoning, "hmm");
    assert!(events.contains(&ProviderEvent::ToolCallStarted {
        block: 1,
        id: "toolu_1".into(),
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
    ); // tool_use -> Stop
}

#[tokio::test]
async fn anthropic_max_tokens_maps_to_length() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;
    request.tools = vec![];

    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(sse_response(&[
            json!({"type": "message_start", "message": {"usage": {"input_tokens": 1}}}),
            json!({"type": "message_delta", "delta": {"stop_reason": "max_tokens"}}),
            json!({"type": "message_stop"}),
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
async fn anthropic_count_tokens_exact() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let request = sample_request();

    Mock::given(method("POST"))
        .and(path("/v1/messages/count_tokens"))
        .and(body_partial_json(json!({"model": "claude-sonnet-4-5"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"input_tokens": 4242})))
        .expect(1)
        .mount(&server)
        .await;

    let m = provider
        .count_input(&request, &creds(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(m.input_tokens, 4242);
    assert_eq!(m.source, TokenMeasurementSource::ExactProvider);
    assert_eq!(m.safety_margin_tokens, 0);
}

#[tokio::test]
async fn anthropic_count_tokens_falls_back_to_heuristic() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let request = sample_request();

    Mock::given(method("POST"))
        .and(path("/v1/messages/count_tokens"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let m = provider
        .count_input(&request, &creds(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(m.source, TokenMeasurementSource::Heuristic);
    assert_eq!(m.safety_margin_tokens, m.input_tokens / 8);
    assert!(m.input_tokens > 0);
}

#[tokio::test]
async fn anthropic_count_tokens_cancel_propagates() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();

    let err = provider
        .count_input(&sample_request(), &creds(), cancel)
        .await
        .unwrap_err();
    assert_eq!(err, ProviderError::Cancelled);
}

#[tokio::test]
async fn anthropic_count_tokens_auth_error_propagates() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();

    Mock::given(method("POST"))
        .and(path("/v1/messages/count_tokens"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;

    let err = provider
        .count_input(&sample_request(), &creds(), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(err, ProviderError::Auth);
}

#[tokio::test]
async fn anthropic_error_normalization() {
    let server = MockServer::start().await;
    let provider = AnthropicProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.provider_options = Value::Null;

    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(429).set_body_string("slow down"))
        .mount(&server)
        .await;

    let err = provider
        .stream(request, &creds(), CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(err, ProviderError::RateLimit);
}

#[tokio::test]
async fn anthropic_capabilities_via_catalog_and_override() {
    let provider = AnthropicProvider::new("http://127.0.0.1:1").unwrap();
    let caps = provider
        .capabilities(
            &ModelId::from("claude-3-5-sonnet"),
            &creds(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(caps.max_output_tokens, 8_192);
    assert!(!caps.supports_reasoning);

    let provider = AnthropicProvider::with_overrides(
        "http://127.0.0.1:1",
        json!({"claude-3-5-sonnet": {
            "context_tokens": 1000, "max_output_tokens": 500,
            "supports_tools": true, "supports_images": false, "supports_reasoning": true
        }}),
    )
    .unwrap();
    let caps = provider
        .capabilities(
            &ModelId::from("claude-3-5-sonnet"),
            &creds(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(caps.max_output_tokens, 500);

    let err = provider
        .capabilities(
            &ModelId::from("mystery"),
            &creds(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ProviderError::InvalidRequest(m) if m.contains("unknown model")));
}

#[test]
fn anthropic_summary_projects_as_merged_user_text() {
    let provider = AnthropicProvider::new("http://127.0.0.1:1").unwrap();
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
    assert_eq!(messages.len(), 1, "summary merges into adjacent user turn");
    assert_eq!(messages[0]["role"], "user");
    let blocks = messages[0]["content"].as_array().unwrap();
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0]["type"], "text");
    assert_eq!(blocks[0]["text"], "[对话摘要]\n之前的对话");
    assert_eq!(blocks[1]["text"], "继续");
}
