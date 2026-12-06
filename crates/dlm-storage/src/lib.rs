//! Object store access for every reader, the deletes writer and validation.
//!
//! One [`Storage`] serves all schemes (`file`, `s3`, `gs`, `az`/`abfss`) and
//! caches one `object_store` client per bucket. Every request goes through a
//! global concurrency limit. URLs are [`ObjectUrl`]s, already normalised.
//!
//! Milestone 1 skeleton (S0): the API other streams build against. S1 adds
//! retries, per-prefix throttling and cloud credential configuration.

use bytes::Bytes;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::{DlmError, Result};
use futures_util::TryStreamExt;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutPayload};
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

#[derive(Debug, Clone)]
pub struct StorageConfig {
    /// Options passed to `object_store` builders (`aws_region`,
    /// `aws_endpoint`, `aws_access_key_id`, `google_service_account`, ...).
    /// Environment variables are read as well.
    pub options: BTreeMap<String, String>,
    /// Requests in flight across the whole process.
    pub max_concurrency: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        StorageConfig {
            options: BTreeMap::new(),
            max_concurrency: 256,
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
}

impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Storage")
            .field("max_concurrency", &self.cfg.max_concurrency)
            .finish()
    }
}

fn storage_err(url: &ObjectUrl, e: impl std::fmt::Display) -> DlmError {
    DlmError::Storage(format!("{url}: {e}"))
}

impl Storage {
    pub fn new(cfg: StorageConfig) -> Self {
        let sem = Arc::new(Semaphore::new(cfg.max_concurrency.max(1)));
        Storage {
            cfg,
            stores: Mutex::new(HashMap::new()),
            sem,
        }
    }

    /// Local filesystem only (tests, local lakes).
    pub fn local() -> Self {
        Storage::new(StorageConfig::default())
    }

    /// The store and in-store path for `url`.
    fn resolve(&self, url: &ObjectUrl) -> Result<(Arc<dyn ObjectStore>, Path)> {
        let parsed = url::Url::parse(url.as_str()).map_err(|e| storage_err(url, e))?;
        let store_key = format!("{}://{}", parsed.scheme(), parsed.host_str().unwrap_or(""));
        let path = if parsed.scheme() == "file" {
            // ObjectUrl keeps file paths decoded; LocalFileSystem::new() roots at `/`.
            Path::from(url.as_str().trim_start_matches("file://").trim_start_matches('/'))
        } else {
            // Keys are kept exactly (already percent-decoded in ObjectUrl).
            let key = url.as_str().splitn(4, '/').nth(3).unwrap_or("");
            Path::from(key)
        };
        let mut stores = self.stores.lock().unwrap();
        if let Some(s) = stores.get(&store_key) {
            return Ok((s.clone(), path));
        }
        let store: Arc<dyn ObjectStore> = if parsed.scheme() == "file" {
            Arc::new(object_store::local::LocalFileSystem::new())
        } else {
            let mut opts: Vec<(String, String)> = std::env::vars()
                .filter(|(k, _)| k.starts_with("AWS_") || k.starts_with("GOOGLE_") || k.starts_with("AZURE_"))
                .map(|(k, v)| (k.to_ascii_lowercase(), v))
                .collect();
            opts.extend(self.cfg.options.iter().map(|(k, v)| (k.clone(), v.clone())));
            let root = url::Url::parse(&store_key).map_err(|e| storage_err(url, e))?;
            let (s, _) = object_store::parse_url_opts(&root, opts).map_err(|e| storage_err(url, e))?;
            Arc::from(s)
        };
        stores.insert(store_key, store.clone());
        Ok((store, path))
    }

    pub async fn head(&self, url: &ObjectUrl) -> Result<ObjectMeta> {
        let (store, path) = self.resolve(url)?;
        let _p = self.sem.acquire().await.map_err(DlmError::other)?;
        let m = store.head(&path).await.map_err(|e| storage_err(url, e))?;
        Ok(ObjectMeta {
            url: url.clone(),
            size: m.size,
            etag: m.e_tag,
            last_modified: Some(TimestampMicros(m.last_modified.timestamp_micros())),
        })
    }

    pub async fn exists(&self, url: &ObjectUrl) -> Result<bool> {
        let (store, path) = self.resolve(url)?;
        let _p = self.sem.acquire().await.map_err(DlmError::other)?;
        match store.head(&path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(storage_err(url, e)),
        }
    }

    pub async fn get(&self, url: &ObjectUrl) -> Result<Bytes> {
        let (store, path) = self.resolve(url)?;
        let _p = self.sem.acquire().await.map_err(DlmError::other)?;
        let r = store.get(&path).await.map_err(|e| storage_err(url, e))?;
        r.bytes().await.map_err(|e| storage_err(url, e))
    }

    pub async fn get_range(&self, url: &ObjectUrl, range: Range<u64>) -> Result<Bytes> {
        let (store, path) = self.resolve(url)?;
        let _p = self.sem.acquire().await.map_err(DlmError::other)?;
        store.get_range(&path, range).await.map_err(|e| storage_err(url, e))
    }

    /// The last `n` bytes (or the whole object if smaller) and the object's size.
    pub async fn get_suffix(&self, url: &ObjectUrl, n: u64) -> Result<(Bytes, u64)> {
        let (store, path) = self.resolve(url)?;
        let _p = self.sem.acquire().await.map_err(DlmError::other)?;
        let opts = GetOptions {
            range: Some(GetRange::Suffix(n)),
            ..Default::default()
        };
        let r = store.get_opts(&path, opts).await.map_err(|e| storage_err(url, e))?;
        let size = r.meta.size;
        let b = r.bytes().await.map_err(|e| storage_err(url, e))?;
        Ok((b, size))
    }

    pub async fn put(&self, url: &ObjectUrl, bytes: Bytes) -> Result<()> {
        let (store, path) = self.resolve(url)?;
        let _p = self.sem.acquire().await.map_err(DlmError::other)?;
        store
            .put(&path, PutPayload::from(bytes))
            .await
            .map_err(|e| storage_err(url, e))?;
        Ok(())
    }

    /// Recursive listing under a directory URL.
    pub async fn list(&self, prefix: &ObjectUrl) -> Result<Vec<ObjectMeta>> {
        let dir = prefix.as_dir();
        let (store, path) = self.resolve(&dir)?;
        let _p = self.sem.acquire().await.map_err(DlmError::other)?;
        let base = url::Url::parse(dir.as_str()).map_err(|e| storage_err(&dir, e))?;
        let scheme_host = format!("{}://{}", base.scheme(), base.host_str().unwrap_or(""));
        let items: Vec<object_store::ObjectMeta> = store
            .list(Some(&path))
            .try_collect()
            .await
            .map_err(|e| storage_err(&dir, e))?;
        items
            .into_iter()
            .map(|m| {
                let url = if base.scheme() == "file" {
                    ObjectUrl::parse(&format!("/{}", m.location))?
                } else {
                    ObjectUrl::parse(&format!("{scheme_host}/{}", m.location))?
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let s = Storage::local();
        let root = ObjectUrl::parse(dir.path().to_str().unwrap()).unwrap();
        let f = root.join("a/b.bin").unwrap();
        s.put(&f, Bytes::from_static(b"hello world")).await.unwrap();
        assert_eq!(s.head(&f).await.unwrap().size, 11);
        assert_eq!(&s.get_range(&f, 6..11).await.unwrap()[..], b"world");
        let (tail, size) = s.get_suffix(&f, 5).await.unwrap();
        assert_eq!((&tail[..], size), (&b"world"[..], 11));
        let listed = s.list(&root).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].url, f);
        assert!(!s.exists(&root.join("nope").unwrap()).await.unwrap());
    }
}
