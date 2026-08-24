//! Shared HTTP client for provider streaming requests.

use futures::StreamExt;
use kaynine_core::error::ProviderError;
use kaynine_core::provider::{CredentialProvider, CredentialRequest};
use std::pin::Pin;
use tokio_util::sync::CancellationToken;

use crate::sse::{ServerEvent, SseParser};

pub type SseStream =
    Pin<Box<dyn futures::Stream<Item = Result<ServerEvent, ProviderError>> + Send>>;

const ERROR_BODY_LIMIT: usize = 4 * 1024;

/// How the bearer credential is attached to requests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthMode {
    /// `Authorization: Bearer {token}` (OpenAI style).
    Bearer,
    /// Custom header, e.g. `x-api-key` (Anthropic style).
    Header(String),
}

#[derive(Debug)]
pub struct ProviderHttpClient {
    client: reqwest::Client,
    base_url: reqwest::Url,
    auth_mode: AuthMode,
    default_headers: Vec<(String, String)>,
}

/// Whether an HTTP status justifies a retry (rate limits + transient 5xx).
pub fn is_retryable_status(status: u16) -> bool {
    status == 429 || (status >= 500 && status != 501)
}

impl ProviderHttpClient {
    pub fn new(base_url: &str) -> Result<Self, ProviderError> {
        Self::build(base_url, AuthMode::Bearer, Vec::new())
    }

    /// Client that sends the bearer token in a custom header plus fixed
    /// default headers (e.g. `anthropic-version`).
    pub fn new_with_header(
        base_url: &str,
        header_name: &str,
        default_headers: Vec<(String, String)>,
    ) -> Result<Self, ProviderError> {
        Self::build(
            base_url,
            AuthMode::Header(header_name.to_string()),
            default_headers,
        )
    }

    fn build(
        base_url: &str,
        auth_mode: AuthMode,
        default_headers: Vec<(String, String)>,
    ) -> Result<Self, ProviderError> {
        let base_url = reqwest::Url::parse(base_url)
            .map_err(|e| ProviderError::InvalidRequest(format!("invalid base url: {e}")))?;
        let client = reqwest::Client::builder()
            // Connect-only timeout: an unreachable gateway fails fast without
            // capping long-running streaming responses.
            .connect_timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| ProviderError::Network(format!("client init: {e}")))?;
        Ok(Self {
            client,
            base_url,
            auth_mode,
            default_headers,
        })
    }

    fn url(&self, path: &str) -> Result<reqwest::Url, ProviderError> {
        self.base_url
            .join(path)
            .map_err(|e| ProviderError::InvalidRequest(format!("invalid path: {e}")))
    }

    fn authorize(&self, request: reqwest::RequestBuilder, bearer: &str) -> reqwest::RequestBuilder {
        match &self.auth_mode {
            AuthMode::Bearer => request.bearer_auth(bearer),
            AuthMode::Header(name) => request.header(name, bearer),
        }
    }

    fn apply_default_headers(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let mut request = request;
        for (k, v) in &self.default_headers {
            request = request.header(k, v);
        }
        request
    }

    /// POST `body` as JSON and return the parsed JSON response (used for
    /// non-streaming endpoints such as Anthropic count_tokens).
    pub async fn post_json(
        &self,
        path: &str,
        body: &serde_json::Value,
        credentials: &dyn CredentialProvider,
        credential_request: CredentialRequest,
        cancel: CancellationToken,
    ) -> Result<serde_json::Value, ProviderError> {
        let creds = credentials
            .resolve(credential_request)
            .await
            .map_err(|_| ProviderError::Auth)?;
        let mut request = self.client.post(self.url(path)?).json(body);
        if let Some(bearer) = creds.bearer.as_deref() {
            request = self.authorize(request, bearer);
        }
        for (k, v) in &creds.headers {
            request = request.header(k, v);
        }
        request = self.apply_default_headers(request);

        let send = request.send();
        let response = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(ProviderError::Cancelled),
            res = send => res,
        }
        .map_err(|e| map_reqwest_error(&e))?;

        let status = response.status();
        if !status.is_success() {
            let body_bytes = response.bytes().await.unwrap_or_default();
            let snippet: String = String::from_utf8_lossy(&body_bytes)
                .chars()
                .take(ERROR_BODY_LIMIT)
                .collect();
            return Err(normalize_status(status.as_u16(), &snippet));
        }
        response
            .json()
            .await
            .map_err(|e| ProviderError::Network(format!("decode json: {e}")))
    }

    /// POST `body` as JSON and return the raw SSE event stream.
    ///
    /// Credentials are resolved fresh on every call so retries never reuse a
    /// stale token (spec §6.4). Cancellation is honoured both while
    /// establishing the request and while streaming events.
    pub async fn post_sse(
        &self,
        path: &str,
        body: &serde_json::Value,
        credentials: &dyn CredentialProvider,
        credential_request: CredentialRequest,
        cancel: CancellationToken,
    ) -> Result<SseStream, ProviderError> {
        let creds = credentials
            .resolve(credential_request)
            .await
            .map_err(|_| ProviderError::Auth)?;

        let mut request = self.client.post(self.url(path)?).json(body);
        if let Some(bearer) = creds.bearer.as_deref() {
            request = self.authorize(request, bearer);
        }
        for (k, v) in &creds.headers {
            request = request.header(k, v);
        }
        request = self.apply_default_headers(request);

        let send = request.timeout(std::time::Duration::MAX).send();
        let response = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(ProviderError::Cancelled),
            res = send => res,
        }
        .map_err(|e| map_reqwest_error(&e))?;

        let status = response.status();
        if !status.is_success() {
            let body_bytes = response.bytes().await.unwrap_or_default();
            let snippet: String = String::from_utf8_lossy(&body_bytes)
                .chars()
                .take(ERROR_BODY_LIMIT)
                .collect();
            return Err(normalize_status(status.as_u16(), &snippet));
        }

        let parser = std::sync::Arc::new(std::sync::Mutex::new(SseParser::new()));
        let cancel_stream = cancel.clone();
        let stream = response
            .bytes_stream()
            .map(move |chunk| chunk.map_err(|e| map_reqwest_error(&e)))
            .flat_map(move |chunk| {
                let events: Vec<Result<ServerEvent, ProviderError>> = match chunk {
                    Ok(bytes) => {
                        if cancel_stream.is_cancelled() {
                            vec![Err(ProviderError::Cancelled)]
                        } else {
                            let mut parser = parser.lock().expect("sse parser poisoned");
                            parser.feed(&bytes).into_iter().map(Ok).collect()
                        }
                    }
                    Err(e) => vec![Err(e)],
                };
                futures::stream::iter(events)
            })
            .take_while(|item| {
                let keep = !matches!(item, Err(ProviderError::Cancelled));
                async move { keep }
            });

        Ok(Box::pin(stream))
    }
}

fn map_reqwest_error(e: &reqwest::Error) -> ProviderError {
    ProviderError::Network(e.to_string())
}

/// Normalize a non-2xx response into a typed ProviderError.
pub fn normalize_status(status: u16, body_snippet: &str) -> ProviderError {
    let snippet = body_snippet.trim();
    let snippet = if snippet.len() > 512 {
        &snippet[..512]
    } else {
        snippet
    };
    match status {
        401 | 403 => ProviderError::Auth,
        429 => ProviderError::RateLimit,
        404 => ProviderError::InvalidRequest(format!("not found: {snippet}")),
        400 => {
            if snippet.contains("context length") || snippet.contains("maximum context") {
                ProviderError::ContextOverflow
            } else {
                ProviderError::InvalidRequest(snippet.to_string())
            }
        }
        413 => ProviderError::ContextOverflow,
        s if (400..500).contains(&s) => ProviderError::InvalidRequest(snippet.to_string()),
        s => ProviderError::Unknown(format!("server error {s}: {snippet}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_statuses() {
        assert!(is_retryable_status(429));
        assert!(is_retryable_status(500));
        assert!(is_retryable_status(503));
        assert!(!is_retryable_status(501));
        assert!(!is_retryable_status(400));
        assert!(!is_retryable_status(401));
    }

    #[test]
    fn status_normalization() {
        assert_eq!(normalize_status(401, "nope"), ProviderError::Auth);
        assert_eq!(normalize_status(429, ""), ProviderError::RateLimit);
        assert!(matches!(
            normalize_status(400, "This model maximum context length is 8192"),
            ProviderError::ContextOverflow
        ));
        assert!(matches!(
            normalize_status(500, "oops"),
            ProviderError::Unknown(msg) if msg.starts_with("server error 500")
        ));
    }

    #[test]
    fn base_url_must_be_valid() {
        assert!(ProviderHttpClient::new("http://127.0.0.1:1").is_ok());
        assert!(ProviderHttpClient::new("not a url").is_err());
    }
}
