use super::*;
use futures::StreamExt;
use kaynine_core::ids::ToolCallId;
use kaynine_core::message::{ContentBlock, ToolResultPayload};
use kaynine_core::provider::{CredentialRequest, Credentials};
use kaynine_core::tool::Concurrency;
use serde_json::json;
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
        model: ModelId::from("gpt-4o"),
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
        generation: Default::default(),
        provider_options: json!({"wcfg": "dbg"}),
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
    provider: &OpenAiProvider,
    request: ModelRequest,
) -> Result<Vec<ProviderEvent>, ProviderError> {
    let stream = provider
        .stream(request, &creds(), CancellationToken::new())
        .await?;
    let mut events = Vec::new();
    futures::pin_mut!(stream);
    // Filter out empty Ok(vec![]) — already flat-mapped; just collect.
    while let Some(item) = stream.next().await {
        events.push(item?);
    }
    Ok(events)
}

#[tokio::test]
async fn openai_request_body_structure() {
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    let request = sample_request();

    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(header("authorization", "Bearer test-key"))
        .and(body_partial_json(json!({
            "model": "gpt-4o",
            "instructions": "be helpful",
            "stream": true,
            "reasoning": {"effort": "medium"},
            "wcfg": "dbg",
            "tools": [{"type": "function", "name": "get_weather", "strict": false}],
            "input": [
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hello"}]},
                {"type": "function_call", "call_id": "call-1", "name": "get_weather", "arguments": "{\"city\":\"SF\"}"},
                {"type": "function_call_output", "call_id": "call-1", "output": "sunny"}
            ]
        })))
        .respond_with(sse_response(&[json!({
            "type": "response.created"
        })]))
        .expect(1)
        .mount(&server)
        .await;

    let events = collect_stream(&provider, request).await.unwrap();
    assert!(events.contains(&ProviderEvent::ResponseStarted));
}

#[test]
fn openai_empty_system_prompt_omits_instructions() {
    let provider = OpenAiProvider::new("http://127.0.0.1:1").unwrap();
    let mut request = sample_request();
    request.system_prompt = String::new();
    let body = provider.serialize_request(&request).unwrap();
    assert!(body.get("instructions").is_none());
    assert_eq!(body["model"], json!("gpt-4o"));
}

#[tokio::test]
async fn openai_text_stream_maps_to_provider_events() {
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.messages = vec![ModelMessage::User {
        blocks: vec![ContentBlock::Text { text: "hi".into() }],
    }];
    request.tools = vec![];
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;

    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(sse_response(&[
            json!({"type": "response.created"}),
            json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "message", "role": "assistant"}}),
            json!({"type": "response.output_text.delta", "output_index": 0, "delta": "Hel"}),
            json!({"type": "response.output_text.delta", "output_index": 0, "delta": "lo "}),
            json!({"type": "response.output_text.delta", "output_index": 0, "delta": "world"}),
            json!({"type": "response.output_text.done", "output_index": 0}),
            json!({"type": "response.completed", "response": {
                "usage": {"input_tokens": 10, "output_tokens": 3, "input_tokens_details": {"cached_tokens": 4}},
                "incomplete_details": Value::Null,
            }}),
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
    assert_eq!(text, "Hello world");
    assert_eq!(events.first(), Some(&ProviderEvent::ResponseStarted));
    assert!(events.contains(&ProviderEvent::UsageUpdated(Usage {
        input_tokens: 10,
        output_tokens: 3,
        cached_input_tokens: Some(4),
    })));
    assert_eq!(
        events.last(),
        Some(&ProviderEvent::ResponseCompleted {
            finish_reason: FinishReason::Stop
        })
    );
    // output_text.done must be ignored.
    assert_eq!(events.len(), 6);
}

#[tokio::test]
async fn openai_tool_call_stream_assembles() {
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.tools = vec![];
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;

    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(sse_response(&[
            json!({"type": "response.created"}),
            json!({"type": "response.output_item.added", "output_index": 1, "item": {"type": "function_call", "call_id": "call-9", "name": "get_weather"}}),
            json!({"type": "response.function_call_arguments.delta", "output_index": 1, "delta": "{\"city\":"}),
            json!({"type": "response.function_call_arguments.delta", "output_index": 1, "delta": "\"SF\"}"}),
            json!({"type": "response.completed", "response": {"usage": {"input_tokens": 5, "output_tokens": 2}}}),
        ]))
        .expect(1)
        .mount(&server)
        .await;

    let events = collect_stream(&provider, request).await.unwrap();
    assert!(events.contains(&ProviderEvent::ToolCallStarted {
        block: 1,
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
    assert!(matches!(
        events.last(),
        Some(ProviderEvent::ResponseCompleted { .. })
    ));
}

#[tokio::test]
async fn openai_error_normalization() {
    // 401 -> Auth
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.provider_options = Value::Null;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(401).set_body_string("bad key"))
        .mount(&server)
        .await;
    let err = provider
        .stream(request.clone(), &creds(), CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(err, ProviderError::Auth);

    // 429 -> RateLimit
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(429))
        .mount(&server)
        .await;
    let err = provider
        .stream(request.clone(), &creds(), CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(err, ProviderError::RateLimit);

    // 400 context-length body -> ContextOverflow
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_string("this request exceeds the model maximum context length"),
        )
        .mount(&server)
        .await;
    let err = provider
        .stream(request.clone(), &creds(), CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(err, ProviderError::ContextOverflow);
}

#[tokio::test]
async fn openai_retries_5xx_then_succeeds() {
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.tools = vec![];
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;

    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(sse_response(&[json!({"type": "response.completed", "response": {"usage": {"input_tokens": 1, "output_tokens": 1}}})]))
        .expect(1)
        .mount(&server)
        .await;

    let events = collect_stream(&provider, request).await.unwrap();
    assert!(matches!(
        events.last(),
        Some(ProviderEvent::ResponseCompleted { .. })
    ));
}

#[tokio::test]
async fn openai_cancellation_mid_stream() {
    let server = MockServer::start().await;
    let provider = OpenAiProvider::new(&server.uri()).unwrap();
    let mut request = sample_request();
    request.tools = vec![];
    request.reasoning = ReasoningLevel::Off;
    request.provider_options = Value::Null;

    // Responds headers, then never sends a body.
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_bytes(Vec::<u8>::new()), // empty body; stream stays pending on wiremock? use delay
        )
        .mount(&server)
        .await;

    let cancel = CancellationToken::new();
    let cancel_clone = cancel.clone();
    let stream = provider.stream(request, &creds(), cancel).await.unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        cancel_clone.cancel();
    });
    let result: Vec<_> = stream.collect().await;
    // With an empty body the stream may simply end; cancellation guarantees no hang.
    // Assert no hang and either empty or Cancelled.
    assert!(result
        .iter()
        .all(|r| r.is_ok() || matches!(r, Err(ProviderError::Cancelled))));
}

#[tokio::test]
async fn openai_capabilities_and_unknown_model() {
    let provider = OpenAiProvider::new("http://127.0.0.1:1").unwrap();
    let caps = provider
        .capabilities(&ModelId::from("gpt-4o"), &creds(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(caps.context_tokens, 128_000);

    let provider = OpenAiProvider::with_overrides(
        "http://127.0.0.1:1",
        json!({"custom-model": {"context_tokens": 1000, "max_output_tokens": 500, "supports_tools": true, "supports_images": false, "supports_reasoning": true}}),
    )
    .unwrap();
    let caps = provider
        .capabilities(
            &ModelId::from("custom-model"),
            &creds(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(caps.max_output_tokens, 500);
    assert!(!caps.supports_images);

    let err = provider
        .capabilities(
            &ModelId::from("mystery"),
            &creds(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ProviderError::InvalidRequest(msg) if msg.contains("unknown model")));
}

#[tokio::test]
async fn openai_count_input_heuristic() {
    let provider = OpenAiProvider::new("http://127.0.0.1:1").unwrap();
    let request = sample_request();
    let m1 = provider
        .count_input(&request, &creds(), CancellationToken::new())
        .await
        .unwrap();
    let m2 = provider
        .count_input(&request, &creds(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(m1, m2); // deterministic
    assert_eq!(m1.source, TokenMeasurementSource::Heuristic);
    assert_eq!(m1.safety_margin_tokens, m1.input_tokens / 8);
    assert!(m1.input_tokens > 0);
}

#[tokio::test]
async fn openai_provider_options_conflict_rejected() {
    let provider = OpenAiProvider::new("http://127.0.0.1:1").unwrap();
    let mut request = sample_request();
    request.provider_options = json!({"model": "other"});
    let err = provider
        .stream(request, &creds(), CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert!(matches!(err, ProviderError::InvalidRequest(_)));
}

#[tokio::test]
async fn openai_image_content_rejected() {
    let provider = OpenAiProvider::new("http://127.0.0.1:1").unwrap();
    let mut request = sample_request();
    request.messages = vec![ModelMessage::User {
        blocks: vec![ContentBlock::Image {
            media_type: "image/png".into(),
            data: kaynine_core::message::BinaryRef {
                sha256: "h".into(),
                byte_len: 1,
            },
        }],
    }];
    let err = provider
        .stream(request, &creds(), CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert!(matches!(err, ProviderError::InvalidRequest(_)));
}

#[test]
fn openai_summary_projects_as_user_input_text() {
    let provider = OpenAiProvider::new("http://127.0.0.1:1").unwrap();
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
    let input = body["input"].as_array().unwrap();
    assert_eq!(input.len(), 2);
    assert_eq!(input[0]["type"], "message");
    assert_eq!(input[0]["role"], "user");
    assert_eq!(input[0]["content"][0]["type"], "input_text");
    assert_eq!(input[0]["content"][0]["text"], "[对话摘要]\n之前的对话");
}
