//! Object store access for every reader, the deletes writer and validation.
//!
//! One [`Storage`] serves all schemes (`file`, `s3`, `gs`, `az`/`abfss`) and
//! caches one `object_store` client per bucket. Every request
//!
//! 1. waits for its per-prefix token bucket (cloud stores, see
//!    [`StorageConfig::per_prefix_rps`] and `throttle.rs`),
//! 2. takes a slot of the global concurrency limit
//!    ([`StorageConfig::max_concurrency`]),
//! 3. is retried with full-jitter exponential backoff on transient errors
//!    ([`RetryPolicy`], `retry.rs`); NotFound and permission errors are never
//!    retried.
//!
//! Cloud credentials and endpoints come from [`StorageConfig::options`] and the
//! environment; the option keys are documented in `cloud.rs`.
//! URLs are [`ObjectUrl`]s, already normalised.

mod cloud;
mod retry;
mod throttle;

pub use retry::{RetryPolicy, is_transient};

use bytes::Bytes;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::{DlmError, Result};
use futures_util::{Stream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutPayload};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use throttle::PrefixThrottle;
use tokio::sync::Semaphore;

#[derive(Debug, Clone)]
pub struct StorageConfig {
    /// Options passed to `object_store` builders. Accepts `object_store`'s
    /// keys (`aws_region`, `aws_endpoint`, `google_service_account`,
    /// `azure_storage_account_key`, `allow_http`, `timeout`, ...) and the
    /// Iceberg-style aliases listed in `cloud.rs` (`s3.endpoint`,
    /// `s3.path-style-access`, `s3.anonymous`, `gcs.service-account-path`,
    /// `adls.sas-token`, ...). `AWS_*`, `GOOGLE_*` and `AZURE_*` environment
    /// variables are read first; options override them.
    pub options: BTreeMap<String, String>,
    /// Requests in flight across the whole process.
    pub max_concurrency: usize,
    /// Requests per second per `(bucket, first key segment)` on cloud stores.
    /// S3 allows ~5,500 GET/HEAD and ~3,500 PUT per second per prefix; the
    /// default 3,500 stays under both. `None` disables throttling.
    pub per_prefix_rps: Option<f64>,
    /// Requests a prefix may issue at once after being idle.
    pub per_prefix_burst: f64,
    /// Retries for transient errors (ours and `object_store`'s HTTP layer).
    pub retry: RetryPolicy,
    /// Default concurrency of bulk helpers such as [`Storage::head_many`].
    pub bulk_concurrency: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        StorageConfig {
            options: BTreeMap::new(),
            max_concurrency: 256,
            per_prefix_rps: Some(3500.0),
            per_prefix_burst: 500.0,
            retry: RetryPolicy::default(),
            bulk_concurrency: 256,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub url: ObjectUrl,
    pub size: u64,
    pub etag: Option<String>,
    pub last_modified: Option<TimestampMicros>,
}

pub struct Storage {
    cfg: StorageConfig,
    stores: Mutex<HashMap<String, Arc<dyn ObjectStore>>>,
    sem: Arc<Semaphore>,
    throttle: Option<PrefixThrottle>,
}

impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Storage")
            .field("max_concurrency", &self.cfg.max_concurrency)
            .field("per_prefix_rps", &self.cfg.per_prefix_rps)
            .finish()
    }
}

fn storage_err(url: &ObjectUrl, e: impl std::fmt::Display) -> DlmError {
    DlmError::Storage(format!("{url}: {e}"))
}

/// Where a URL lives: its store, in-store path and throttle key.
struct Resolved {
    store: Arc<dyn ObjectStore>,
    path: Path,
    throttle_key: Option<String>,
    /// `scheme://authority` (`file://` for local paths).
    store_key: String,
}

/// Split a normalised URL into `scheme://authority` and the object key.
fn split_url(url: &str) -> (String, &str, &str) {
    let (scheme, rest) = url.split_once("://").unwrap_or(("", url));
    if scheme == "file" {
        return ("file://".to_string(), scheme, rest);
    }
    let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
    (format!("{scheme}://{authority}"), scheme, key)
}

impl Storage {
    pub fn new(cfg: StorageConfig) -> Self {
        let sem = Arc::new(Semaphore::new(cfg.max_concurrency.max(1)));
        let throttle = cfg
            .per_prefix_rps
            .filter(|r| *r > 0.0)
            .map(|r| PrefixThrottle::new(r, cfg.per_prefix_burst));
        Storage {
            cfg,
            stores: Mutex::new(HashMap::new()),
            sem,
            throttle,
        }
    }

    /// Local filesystem only (tests, local lakes).
    pub fn local() -> Self {
        Storage::new(StorageConfig::default())
    }

    pub fn config(&self) -> &StorageConfig {
        &self.cfg
    }

    /// Serve every URL under `root` (`scheme://authority`, e.g. `s3://bucket`
    /// or `mem://test`) from `store`. Used for tests (in-memory or
    /// fault-injecting stores) and for callers that build their own clients.
    pub fn register_store(&self, root: &str, store: Arc<dyn ObjectStore>) {
        let (key, _, _) = split_url(root.trim_end_matches('/'));
        self.stores.lock().unwrap().insert(key, store);
    }

    fn resolve(&self, url: &ObjectUrl) -> Result<Resolved> {
        let (store_key, scheme, key) = split_url(url.as_str());
        let path = if scheme == "file" {
            // ObjectUrl keeps file paths decoded; LocalFileSystem::new() roots
            // at `/` and maps Path's encoded form back to the file name.
            Path::from(key.trim_start_matches('/'))
        } else {
            // Cloud keys are sent as Path's raw string, so keep the key exactly
            // when it is a valid Path (Path::from would percent-encode `%`,
            // `~`, `#`, ... and address a different key).
            Path::parse(key).unwrap_or_else(|_| Path::from(key))
        };
        let throttle_key = (scheme != "file" && self.throttle.is_some()).then(|| throttle::prefix_key(&store_key, key));
        let mut stores = self.stores.lock().unwrap();
        if let Some(s) = stores.get(&store_key) {
            return Ok(Resolved {
                store: s.clone(),
                path,
                throttle_key,
                store_key,
            });
        }
        let store: Arc<dyn ObjectStore> = if scheme == "file" {
            Arc::new(object_store::local::LocalFileSystem::new())
        } else if let Some(provider) = cloud::Provider::for_scheme(scheme) {
            cloud::build_store(&store_key, provider, &self.cfg.options, &self.cfg.retry)?
        } else {
            let opts: Vec<(String, String)> = self.cfg.options.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            let root = url::Url::parse(&store_key).map_err(|e| storage_err(url, e))?;
            let (s, _) = object_store::parse_url_opts(&root, opts).map_err(|e| storage_err(url, e))?;
            Arc::from(s)
        };
        stores.insert(store_key.clone(), store.clone());
        Ok(Resolved {
            store,
            path,
            throttle_key,
            store_key,
        })
    }

    /// Run `op` against the store for `url` with throttling, the global
    /// concurrency limit and retries on transient errors.
    async fn run<T, F, Fut>(&self, url: &ObjectUrl, mut op: F) -> Result<T>
    where
        F: FnMut(Arc<dyn ObjectStore>, Path) -> Fut,
        Fut: Future<Output = object_store::Result<T>>,
    {
        let r = self.resolve(url)?;
        let mut attempt: u32 = 0;
        loop {
            if let (Some(t), Some(k)) = (&self.throttle, &r.throttle_key) {
                t.acquire(k).await;
            }
            let res = {
                let _permit = self.sem.acquire().await.map_err(DlmError::other)?;
                op(r.store.clone(), r.path.clone()).await
            };
            match res {
                Ok(v) => return Ok(v),
                Err(e) if (attempt as usize) < self.cfg.retry.max_retries && is_transient(&e) => {
                    attempt += 1;
                    tokio::time::sleep(self.cfg.retry.backoff(attempt)).await;
                }
                Err(e) if attempt > 0 => {
                    return Err(storage_err(url, format!("{e} (after {attempt} retries)")));
                }
                Err(e) => return Err(storage_err(url, e)),
            }
        }
    }

    pub async fn head(&self, url: &ObjectUrl) -> Result<ObjectMeta> {
        let m = self.run(url, |s, p| async move { s.head(&p).await }).await?;
        Ok(ObjectMeta {
            url: url.clone(),
            size: m.size,
            etag: m.e_tag,
            last_modified: Some(TimestampMicros(m.last_modified.timestamp_micros())),
        })
    }

    pub async fn exists(&self, url: &ObjectUrl) -> Result<bool> {
        self.run(url, |s, p| async move {
            match s.head(&p).await {
                Ok(_) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(e) => Err(e),
            }
        })
        .await
    }

    pub async fn get(&self, url: &ObjectUrl) -> Result<Bytes> {
        self.run(url, |s, p| async move { s.get(&p).await?.bytes().await })
            .await
    }

    pub async fn get_range(&self, url: &ObjectUrl, range: Range<u64>) -> Result<Bytes> {
        self.run(url, |s, p| {
            let range = range.clone();
            async move { s.get_range(&p, range).await }
        })
        .await
    }

    /// The last `n` bytes (or the whole object if smaller) and the object's size.
    pub async fn get_suffix(&self, url: &ObjectUrl, n: u64) -> Result<(Bytes, u64)> {
        self.run(url, |s, p| async move {
            let opts = GetOptions {
                range: Some(GetRange::Suffix(n)),
                ..Default::default()
            };
            let r = s.get_opts(&p, opts).await?;
            let size = r.meta.size;
            Ok((r.bytes().await?, size))
        })
        .await
    }

    pub async fn put(&self, url: &ObjectUrl, bytes: Bytes) -> Result<()> {
        self.run(url, |s, p| {
            let payload = PutPayload::from(bytes.clone());
            async move { s.put(&p, payload).await.map(|_| ()) }
        })
        .await
    }

    /// Recursive listing under a directory URL.
    pub async fn list(&self, prefix: &ObjectUrl) -> Result<Vec<ObjectMeta>> {
        let dir = prefix.as_dir();
        let items: Vec<object_store::ObjectMeta> = self
            .run(&dir, |s, p| async move { s.list(Some(&p)).try_collect().await })
            .await?;
        let store_key = self.resolve(&dir)?.store_key;
        items
            .into_iter()
            .map(|m| {
                let url = if store_key == "file://" {
                    ObjectUrl::parse(&format!("/{}", m.location))?
                } else {
                    ObjectUrl::parse(&format!("{store_key}/{}", m.location.as_ref()))?
                };
                Ok(ObjectMeta {
                    url,
                    size: m.size,
                    etag: m.e_tag,
                    last_modified: Some(TimestampMicros(m.last_modified.timestamp_micros())),
                })
            })
            .collect()
    }

    /// HEAD every URL with at most [`StorageConfig::bulk_concurrency`]
    /// requests in flight; results are in input order.
    pub async fn head_many(&self, urls: &[ObjectUrl]) -> Vec<Result<ObjectMeta>> {
        map_concurrent(urls.iter(), self.cfg.bulk_concurrency, |u| self.head(u)).await
    }
}

/// Apply `f` to every item with at most `limit` futures in flight and collect
/// the outputs in input order.
pub async fn map_concurrent<I, T, R, F, Fut>(items: I, limit: usize, f: F) -> Vec<R>
where
    I: IntoIterator<Item = T>,
    F: FnMut(T) -> Fut,
    Fut: Future<Output = R>,
{
    futures_util::stream::iter(items)
        .map(f)
        .buffered(limit.max(1))
        .collect()
        .await
}

/// Like [`map_concurrent`] but yields outputs as they complete (unordered),
/// so callers can stream results without holding them all.
pub fn stream_concurrent<I, T, R, F, Fut>(items: I, limit: usize, f: F) -> impl Stream<Item = R>
where
    I: IntoIterator<Item = T>,
    F: FnMut(T) -> Fut,
    Fut: Future<Output = R>,
{
    futures_util::stream::iter(items).map(f).buffer_unordered(limit.max(1))
}

#[cfg(test)]
mod tests;
