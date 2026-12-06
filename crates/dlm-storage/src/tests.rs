use super::*;
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::{CopyOptions, GetResult, ListResult, MultipartUpload, PutMultipartOptions, PutOptions, PutResult};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[tokio::test]
async fn local_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let s = Storage::local();
    let root = ObjectUrl::parse(dir.path().to_str().unwrap()).unwrap();
    let f = root.join("a/b.bin").unwrap();
    s.put(&f, Bytes::from_static(b"hello world")).await.unwrap();
    assert_eq!(s.head(&f).await.unwrap().size, 11);
    assert_eq!(&s.get_range(&f, 6..11).await.unwrap()[..], b"world");
    assert_eq!(&s.get(&f).await.unwrap()[..], b"hello world");
    let (tail, size) = s.get_suffix(&f, 5).await.unwrap();
    assert_eq!((&tail[..], size), (&b"world"[..], 11));
    let (all, size) = s.get_suffix(&f, 64).await.unwrap();
    assert_eq!((all.len(), size), (11, 11));
    let listed = s.list(&root).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].url, f);
    assert!(!s.exists(&root.join("nope").unwrap()).await.unwrap());
    assert!(s.exists(&f).await.unwrap());
}

#[tokio::test]
async fn head_many_keeps_order_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let s = Storage::local();
    let root = ObjectUrl::parse(dir.path().to_str().unwrap()).unwrap();
    let mut urls = Vec::new();
    for i in 0..20 {
        let u = root.join(&format!("f{i}.bin")).unwrap();
        s.put(&u, Bytes::from(vec![0u8; i])).await.unwrap();
        urls.push(u);
    }
    urls.insert(5, root.join("missing.bin").unwrap());
    let res = s.head_many(&urls).await;
    assert_eq!(res.len(), 21);
    assert!(res[5].is_err());
    for (i, r) in res.iter().enumerate().filter(|(i, _)| *i != 5) {
        let m = r.as_ref().unwrap();
        assert_eq!(m.url, urls[i]);
    }
    assert_eq!(res[20].as_ref().unwrap().size, 19);
}

#[tokio::test]
async fn map_concurrent_bounds_in_flight() {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let out = map_concurrent(0..50u32, 4, |i| {
        let (f, p) = (in_flight.clone(), peak.clone());
        async move {
            let now = f.fetch_add(1, Ordering::SeqCst) + 1;
            p.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(2)).await;
            f.fetch_sub(1, Ordering::SeqCst);
            i * 2
        }
    })
    .await;
    assert_eq!(out, (0..50).map(|i| i * 2).collect::<Vec<_>>());
    assert!(peak.load(Ordering::SeqCst) <= 4);
    let mut s: Vec<u32> = stream_concurrent(0..10u32, 3, |i| async move { i }).collect().await;
    s.sort();
    assert_eq!(s, (0..10).collect::<Vec<_>>());
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    SlowDown,
    Timeout,
    Reset,
    Forbidden,
    BadRequest,
}

impl Fault {
    fn error(self) -> object_store::Error {
        match self {
            Fault::SlowDown => object_store::Error::Generic {
                store: "flaky",
                source:
                    "Server returned non-2xx status code: 503 Service Unavailable: <Error><Code>SlowDown</Code></Error>"
                        .into(),
            },
            Fault::Timeout => object_store::Error::Generic {
                store: "flaky",
                source: Box::new(std::io::Error::new(std::io::ErrorKind::TimedOut, "request timed out")),
            },
            Fault::Reset => object_store::Error::Generic {
                store: "flaky",
                source: Box::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
            },
            Fault::Forbidden => object_store::Error::PermissionDenied {
                path: "x".into(),
                source: "403 Forbidden".into(),
            },
            Fault::BadRequest => object_store::Error::Generic {
                store: "flaky",
                source: "Server returned non-2xx status code: 400 Bad Request".into(),
            },
        }
    }
}

/// InMemory with scripted failures on reads, writes and listings.
#[derive(Debug, Default)]
struct FlakyStore {
    inner: InMemory,
    faults: Mutex<VecDeque<Fault>>,
    calls: AtomicUsize,
}

impl FlakyStore {
    fn with_faults(faults: &[Fault]) -> Arc<Self> {
        Arc::new(FlakyStore {
            faults: Mutex::new(faults.iter().copied().collect()),
            ..Default::default()
        })
    }
    fn next_fault(&self) -> Option<object_store::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.faults.lock().unwrap().pop_front().map(Fault::error)
    }
}

impl std::fmt::Display for FlakyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FlakyStore")
    }
}

#[async_trait]
impl ObjectStore for FlakyStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let Some(e) = self.next_fault() {
            return Err(e);
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if let Some(e) = self.next_fault() {
            return Err(e);
        }
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if let Some(e) = self.next_fault() {
            return futures_util::stream::once(async move { Err(e) }).boxed();
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn fast_retry_cfg(max_retries: usize) -> StorageConfig {
    StorageConfig {
        retry: RetryPolicy {
            max_retries,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(5),
            ..Default::default()
        },
        per_prefix_rps: None,
        ..Default::default()
    }
}

async fn seeded(faults: &[Fault], cfg: StorageConfig) -> (Storage, Arc<FlakyStore>, ObjectUrl) {
    let store = FlakyStore::with_faults(&[]);
    let s = Storage::new(cfg);
    s.register_store("mem://bucket", store.clone());
    let u = ObjectUrl::parse("mem://bucket/t/data/a.bin").unwrap();
    s.put(&u, Bytes::from_static(b"0123456789")).await.unwrap();
    store.faults.lock().unwrap().extend(faults.iter().copied());
    store.calls.store(0, Ordering::SeqCst);
    (s, store, u)
}

#[tokio::test]
async fn retries_transient_errors_until_success() {
    let (s, store, u) = seeded(&[Fault::SlowDown, Fault::Timeout, Fault::Reset], fast_retry_cfg(3)).await;
    assert_eq!(&s.get_range(&u, 2..5).await.unwrap()[..], b"234");
    assert_eq!(store.calls.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn gives_up_after_max_retries() {
    let (s, store, u) = seeded(&[Fault::SlowDown; 5], fast_retry_cfg(2)).await;
    let e = s.head(&u).await.unwrap_err().to_string();
    assert!(e.contains("after 2 retries"), "{e}");
    assert_eq!(store.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn never_retries_permanent_errors() {
    for f in [Fault::Forbidden, Fault::BadRequest] {
        let (s, store, u) = seeded(&[f, f, f], fast_retry_cfg(3)).await;
        assert!(s.get(&u).await.is_err());
        assert_eq!(store.calls.load(Ordering::SeqCst), 1, "{f:?}");
    }
    // NotFound: one call, no retry; exists() maps it to false.
    let (s, store, u) = seeded(&[], fast_retry_cfg(3)).await;
    let _ = &u;
    let missing = ObjectUrl::parse("mem://bucket/t/nope.bin").unwrap();
    assert!(s.head(&missing).await.is_err());
    assert_eq!(store.calls.load(Ordering::SeqCst), 1);
    assert!(!s.exists(&missing).await.unwrap());
}

#[tokio::test]
async fn retries_puts_and_lists() {
    let (s, store, u) = seeded(&[Fault::Reset, Fault::SlowDown], fast_retry_cfg(3)).await;
    s.put(&u, Bytes::from_static(b"x")).await.unwrap();
    let listed = s.list(&ObjectUrl::parse("mem://bucket/t").unwrap()).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].url, u);
    assert_eq!(store.calls.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn keys_with_special_characters_round_trip() {
    let store = Arc::new(InMemory::new());
    let s = Storage::new(fast_retry_cfg(0));
    s.register_store("mem://b", store.clone());
    // `~` and `#` would be percent-encoded by Path::from.
    let u = ObjectUrl::parse("mem://b/t/k=a~b#c/x.bin").unwrap();
    s.put(&u, Bytes::from_static(b"1")).await.unwrap();
    let raw: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(raw[0].location.as_ref(), "t/k=a~b#c/x.bin");
    let listed = s.list(&ObjectUrl::parse("mem://b/t").unwrap()).await.unwrap();
    assert_eq!(listed[0].url, u);
}

#[tokio::test(start_paused = true)]
async fn per_prefix_throttle_applies_to_cloud_stores() {
    let cfg = StorageConfig {
        per_prefix_rps: Some(100.0),
        per_prefix_burst: 1.0,
        ..fast_retry_cfg(0)
    };
    let s = Storage::new(cfg);
    s.register_store("mem://bucket", Arc::new(InMemory::new()));
    let a = ObjectUrl::parse("mem://bucket/t1/x").unwrap();
    let b = ObjectUrl::parse("mem://bucket/t2/x").unwrap();
    let start = tokio::time::Instant::now();
    for _ in 0..51 {
        let _ = s.exists(&a).await.unwrap();
    }
    let took = start.elapsed();
    assert!(took >= Duration::from_millis(490), "{took:?}");
    // A different first segment has its own bucket.
    let start = tokio::time::Instant::now();
    let _ = s.exists(&b).await.unwrap();
    assert!(start.elapsed() < Duration::from_millis(5));
}
