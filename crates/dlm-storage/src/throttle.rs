//! Per-prefix request throttling.
//!
//! S3 scales request rate per key prefix: about 3,500 PUT/COPY/POST/DELETE and
//! 5,500 GET/HEAD requests per second per partitioned prefix
//! (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html>).
//! A footer scan at 1,000 requests in flight easily exceeds that against one
//! table, and S3 answers with `503 SlowDown`. We keep one token bucket per
//! `(scheme://bucket, first key segment)` and delay requests that would exceed
//! the configured rate. The first key segment is usually the table (or
//! warehouse) directory, which is as fine-grained as S3's initial partitioning.
//!
//! The bucket uses virtual scheduling: a request takes a token even when none
//! is left (the balance goes negative) and sleeps until its slot arrives, so
//! waiters are served in arrival order without a queue.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last: Instant,
}

#[derive(Debug)]
pub(crate) struct PrefixThrottle {
    rate: f64,
    burst: f64,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl PrefixThrottle {
    /// `rate` requests per second, up to `burst` at once after idling.
    pub(crate) fn new(rate: f64, burst: f64) -> Self {
        PrefixThrottle {
            rate: rate.max(f64::MIN_POSITIVE),
            burst: burst.max(1.0),
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Reserve one request slot for `key`; returns how long to wait first.
    pub(crate) fn reserve(&self, key: &str) -> Duration {
        let now = Instant::now();
        let mut buckets = self.buckets.lock().unwrap();
        let b = buckets.entry(key.to_string()).or_insert(Bucket {
            tokens: self.burst,
            last: now,
        });
        let elapsed = now.saturating_duration_since(b.last).as_secs_f64();
        b.tokens = (b.tokens + elapsed * self.rate).min(self.burst);
        b.last = now;
        b.tokens -= 1.0;
        if b.tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(-b.tokens / self.rate)
        }
    }

    pub(crate) async fn acquire(&self, key: &str) {
        let wait = self.reserve(key);
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

/// Throttle key for an object: `scheme://authority/first-segment`.
pub(crate) fn prefix_key(store_key: &str, object_key: &str) -> String {
    let first = object_key.trim_start_matches('/').split('/').next().unwrap_or("");
    format!("{store_key}/{first}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_keys() {
        assert_eq!(prefix_key("s3://b", "wh/t1/data/x.parquet"), "s3://b/wh");
        assert_eq!(prefix_key("s3://b", "x.parquet"), "s3://b/x.parquet");
        assert_eq!(prefix_key("s3://b", ""), "s3://b/");
    }

    #[tokio::test(start_paused = true)]
    async fn rate_is_enforced_per_prefix() {
        let t = PrefixThrottle::new(100.0, 10.0);
        // Burst of 10 is free, the next 90 need 0.9 s at 100/s.
        let start = Instant::now();
        for _ in 0..100 {
            t.acquire("s3://b/a").await;
        }
        let took = start.elapsed();
        assert!(took >= Duration::from_millis(890), "{took:?}");
        assert!(took <= Duration::from_millis(950), "{took:?}");
        // Another prefix is independent.
        let start = Instant::now();
        for _ in 0..10 {
            t.acquire("s3://b/other").await;
        }
        assert!(start.elapsed() < Duration::from_millis(5));
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_waiters_are_spread_out() {
        let t = std::sync::Arc::new(PrefixThrottle::new(50.0, 1.0));
        let start = Instant::now();
        let mut hs = Vec::new();
        for _ in 0..51 {
            let t = t.clone();
            hs.push(tokio::spawn(async move { t.acquire("k").await }));
        }
        for h in hs {
            h.await.unwrap();
        }
        // 1 free + 50 at 50/s = ~1 s.
        let took = start.elapsed();
        assert!(
            took >= Duration::from_millis(990) && took <= Duration::from_millis(1050),
            "{took:?}"
        );
    }
}
