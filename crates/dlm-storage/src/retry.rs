//! Retry policy and transient-error classification.
//!
//! Two layers retry:
//! 1. `object_store`'s own HTTP client (cloud stores only), configured from
//!    [`RetryPolicy`] through [`RetryPolicy::object_store_config`]. It retries
//!    5xx, 429 and connection errors per request (`client/retry.rs`
//!    `RetryableRequest::send`), but not body-decoding errors or timeouts on
//!    non-idempotent requests.
//! 2. This module, around every [`crate::Storage`] operation, for whatever
//!    surfaces from layer 1 or from a store without its own retries (local
//!    filesystem, test doubles): full-jitter exponential backoff on transient
//!    errors only. NotFound, permission, precondition and invalid-input errors
//!    are never retried.

use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    /// Retries after the first attempt in our own layer. 0 disables it.
    pub max_retries: usize,
    /// Backoff cap for attempt 1; doubles (times `multiplier`) per attempt.
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub multiplier: f64,
    /// Retries per HTTP request inside `object_store` (cloud stores).
    pub store_max_retries: usize,
    /// Give up retrying inside `object_store` after this long per request.
    pub store_retry_timeout: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_retries: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
            multiplier: 2.0,
            store_max_retries: 10,
            store_retry_timeout: Duration::from_secs(180),
        }
    }
}

impl RetryPolicy {
    /// No retries in either layer (tests).
    pub fn none() -> Self {
        RetryPolicy {
            max_retries: 0,
            store_max_retries: 0,
            ..Default::default()
        }
    }

    /// Full-jitter backoff for retry number `attempt` (1-based): a uniform
    /// draw from `[0, min(max_backoff, initial * multiplier^(attempt-1))]`.
    pub fn backoff(&self, attempt: u32) -> Duration {
        let cap = self.backoff_cap(attempt);
        if cap.is_zero() {
            return cap;
        }
        let f: f64 = rand::random_range(0.0..=1.0);
        cap.mul_f64(f)
    }

    pub(crate) fn backoff_cap(&self, attempt: u32) -> Duration {
        let exp = self.multiplier.max(1.0).powi(attempt.saturating_sub(1).min(64) as i32);
        let secs = (self.initial_backoff.as_secs_f64() * exp).min(self.max_backoff.as_secs_f64());
        Duration::from_secs_f64(secs.max(0.0))
    }

    pub fn object_store_config(&self) -> object_store::RetryConfig {
        object_store::RetryConfig {
            backoff: object_store::BackoffConfig {
                init_backoff: self.initial_backoff,
                max_backoff: self.max_backoff,
                base: self.multiplier.max(1.0),
            },
            max_retries: self.store_max_retries,
            retry_timeout: self.store_retry_timeout,
        }
    }
}

/// Phrases (lowercased) that mark a transient failure in an error chain.
/// `object_store`'s HTTP errors render as "... Server returned non-2xx status
/// code: 503 Service Unavailable: <body>" (client/retry.rs `RetryError`), S3
/// throttling bodies carry `SlowDown`, GCS/Azure use 429/503.
const TRANSIENT_MARKERS: &[&str] = &[
    "status code: 500",
    "status code: 502",
    "status code: 503",
    "status code: 504",
    "status code: 429",
    "slowdown",
    "slow down",
    "too many requests",
    "service unavailable",
    "internalerror",
    "requesttimeout",
    "throttl",
    "timed out",
    "timeout",
    "connection reset",
    "connection closed",
    "connection aborted",
    "connection refused",
    "broken pipe",
    "unexpected eof",
    "error decoding response body",
    "temporarily unavailable",
];

/// True if retrying `e` may succeed.
pub fn is_transient(e: &object_store::Error) -> bool {
    use object_store::Error as E;
    match e {
        E::Generic { source, .. } => chain_is_transient(source.as_ref()),
        // NotFound, PermissionDenied, Unauthenticated, Precondition,
        // NotModified, AlreadyExists, InvalidPath, NotSupported,
        // NotImplemented, UnknownConfigurationKey, JoinError: deterministic.
        _ => false,
    }
}

fn chain_is_transient(e: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = cur {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            use std::io::ErrorKind as K;
            match io.kind() {
                K::TimedOut
                | K::ConnectionReset
                | K::ConnectionAborted
                | K::ConnectionRefused
                | K::BrokenPipe
                | K::UnexpectedEof
                | K::Interrupted
                | K::WouldBlock => return true,
                K::NotFound | K::PermissionDenied | K::InvalidInput | K::InvalidData => return false,
                _ => {}
            }
        }
        let msg = err.to_string().to_ascii_lowercase();
        if TRANSIENT_MARKERS.iter().any(|m| msg.contains(m)) {
            return true;
        }
        cur = err.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generic(msg: &str) -> object_store::Error {
        object_store::Error::Generic {
            store: "test",
            source: msg.to_string().into(),
        }
    }

    #[test]
    fn classification() {
        assert!(is_transient(&generic(
            "Server returned non-2xx status code: 503 Service Unavailable: <Code>SlowDown</Code>"
        )));
        assert!(is_transient(&generic("operation timed out")));
        assert!(is_transient(&object_store::Error::Generic {
            store: "test",
            source: Box::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        }));
        assert!(!is_transient(&generic(
            "Server returned non-2xx status code: 400 Bad Request"
        )));
        assert!(!is_transient(&object_store::Error::NotFound {
            path: "x".into(),
            source: "timeout".into(),
        }));
        assert!(!is_transient(&object_store::Error::PermissionDenied {
            path: "x".into(),
            source: "503".into(),
        }));
        assert!(!is_transient(&object_store::Error::Generic {
            store: "test",
            source: Box::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        }));
    }

    #[test]
    fn backoff_grows_and_caps() {
        let p = RetryPolicy::default();
        assert_eq!(p.backoff_cap(1), Duration::from_millis(100));
        assert_eq!(p.backoff_cap(2), Duration::from_millis(200));
        assert_eq!(p.backoff_cap(4), Duration::from_millis(800));
        assert_eq!(p.backoff_cap(30), Duration::from_secs(5));
        for a in 1..10 {
            assert!(p.backoff(a) <= p.backoff_cap(a));
        }
    }
}
