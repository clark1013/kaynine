//! Retry with exponential backoff for provider stream establishment.

use kaynine_core::error::ProviderError;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_delay_ms: 500,
            max_delay_ms: 4000,
        }
    }
}

/// Whether a `ProviderError` is transient and worth retrying.
pub fn is_retryable_error(e: &ProviderError) -> bool {
    match e {
        ProviderError::RateLimit | ProviderError::Network(_) => true,
        ProviderError::Unknown(msg) => msg.contains("server error"),
        _ => false,
    }
}

/// Execute `attempt` with backoff until a stream is established.
///
/// Note: the attempt future must resolve once response headers are OK; only
/// stream *establishment* is retried — once semantic output could have been
/// produced, errors are surfaced to the caller instead.
pub async fn execute_with_retry<F, Fut, T>(
    policy: &RetryPolicy,
    cancel: &CancellationToken,
    mut attempt: F,
) -> Result<T, ProviderError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ProviderError>>,
{
    let mut attempt_no: u32 = 0;
    loop {
        attempt_no += 1;
        let result = {
            let fut = attempt();
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(ProviderError::Cancelled),
                res = fut => res,
            }
        };
        match result {
            Ok(stream) => return Ok(stream),
            Err(e) => {
                if matches!(e, ProviderError::Cancelled) {
                    return Err(e);
                }
                if attempt_no >= policy.max_attempts || !is_retryable_error(&e) {
                    return Err(e);
                }
                let delay = backoff_delay(policy, attempt_no);
                tracing::warn!(
                    attempt = attempt_no,
                    delay_ms = delay,
                    error = %e,
                    "provider attempt failed, retrying"
                );
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(ProviderError::Cancelled),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(delay)) => {}
                }
            }
        }
    }
}

fn backoff_delay(policy: &RetryPolicy, failed_attempts: u32) -> u64 {
    let shift = failed_attempts.saturating_sub(1).min(31);
    policy
        .base_delay_ms
        .saturating_mul(1u64 << shift)
        .min(policy.max_delay_ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use kaynine_core::provider::{ProviderEvent, ProviderStream};

    fn ok_stream() -> ProviderStream {
        let events = vec![Ok::<_, ProviderError>(ProviderEvent::ResponseStarted)];
        Box::pin(futures::stream::iter(events))
    }

    #[tokio::test]
    async fn retries_rate_limit_then_succeeds() {
        let policy = RetryPolicy {
            base_delay_ms: 1,
            ..RetryPolicy::default()
        };
        let mut calls = 0;
        let stream = execute_with_retry(&policy, &CancellationToken::new(), || {
            calls += 1;
            let result = if calls <= 2 {
                Err(ProviderError::RateLimit)
            } else {
                Ok(ok_stream())
            };
            async move { result }
        })
        .await
        .unwrap();
        let events: Vec<_> = stream.collect().await;
        assert_eq!(events.len(), 1);
        assert_eq!(calls, 3);
    }

    #[tokio::test]
    async fn auth_error_returns_immediately() {
        let policy = RetryPolicy {
            base_delay_ms: 1,
            ..RetryPolicy::default()
        };
        let mut calls = 0;
        let err = execute_with_retry(&policy, &CancellationToken::new(), || {
            calls += 1;
            let result = Err::<ProviderStream, _>(ProviderError::Auth);
            async move { result }
        })
        .await
        .map(|_| ())
        .err()
        .unwrap();
        assert_eq!(err, ProviderError::Auth);
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn cancel_during_backoff_returns_cancelled() {
        let policy = RetryPolicy {
            base_delay_ms: 10_000,
            ..RetryPolicy::default()
        };
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            cancel_clone.cancel();
        });
        let mut calls = 0;
        let err = execute_with_retry(&policy, &cancel, || {
            calls += 1;
            let result = Err::<ProviderStream, _>(ProviderError::RateLimit);
            async move { result }
        })
        .await
        .map(|_| ())
        .err()
        .unwrap();
        assert_eq!(err, ProviderError::Cancelled);
        assert_eq!(calls, 1);
    }

    #[test]
    fn backoff_is_capped() {
        let policy = RetryPolicy::default();
        assert_eq!(backoff_delay(&policy, 1), 500);
        assert_eq!(backoff_delay(&policy, 2), 1000);
        assert_eq!(backoff_delay(&policy, 4), 4000);
        assert_eq!(backoff_delay(&policy, 9), 4000);
    }

    #[test]
    fn retryable_error_classification() {
        assert!(is_retryable_error(&ProviderError::RateLimit));
        assert!(is_retryable_error(&ProviderError::Network("x".into())));
        assert!(is_retryable_error(&ProviderError::Unknown(
            "server error 503: bad".into()
        )));
        assert!(!is_retryable_error(&ProviderError::Auth));
        assert!(!is_retryable_error(&ProviderError::Cancelled));
        assert!(!is_retryable_error(&ProviderError::InvalidRequest(
            "x".into()
        )));
    }
}
