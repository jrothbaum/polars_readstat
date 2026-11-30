//! [`ReadSource`] backed by [`object_store`] — the same crate Polars itself
//! uses for `s3://`/`gs://`/`az://` (and friends) scan paths, already
//! present in this crate's dependency graph transitively via
//! `polars-error`. `ObjectStoreSource` works with any
//! `object_store::ObjectStore` backend (S3, GCS, Azure, a local
//! MinIO/localstack instance for testing); [`ObjectStoreSource::from_url`]
//! is the entry point for all of them.
//!
//! `from_url` builds the store with the same credential/region resolution Polars
//! uses (see [`crate::cloud_config`]: environment, shared AWS files, then explicit
//! `options`), on top of [`object_store`]'s scheme dispatch. It recognizes `s3://`/`s3a://` (AWS/S3-compatible,
//! e.g. MinIO via an endpoint override), `gs://` (GCS), and
//! `az://`/`abfs://`/`abfss://`/`adl://`/`azure://` (Azure, including the
//! `https://<account>.blob.core.windows.net/...` form) in one call, and the
//! `options` map is parsed per-scheme by that provider's own config-key enum
//! (`AmazonS3ConfigKey`/`GoogleConfigKey`/`AzureConfigKey`) — the exact same
//! types Polars' `storage_options` parses into, so the accepted key names
//! (`aws_access_key_id`, `aws_region`, `aws_endpoint_url`; `service_account`,
//! `service_account_key`; `account_name`, `account_key`, `sas_token`,
//! `tenant_id`, ...) match what `pl.scan_parquet(path, storage_options=...)`
//! documents for each provider.
//!
//! Gated behind the `cloud` feature — it pulls in `object_store`'s cloud
//! networking stack (reqwest, AWS/GCP/Azure request signing, etc.), which
//! the six local/in-memory format readers have no need for. Named to match
//! polars-io's own umbrella feature for the same thing.

use crate::source::{ReadSeek, ReadSource};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use std::io::{Error as IoError, ErrorKind, Read, Result as IoResult, Seek, SeekFrom};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;
use url::Url;

/// One background runtime, shared by every `ObjectStoreSource` in the
/// process. This crate's parallel readers are plain OS threads
/// (`std::thread::spawn`), not async tasks, so each one just blocks on this
/// runtime while its chunk downloads — a multi-threaded runtime lets those
/// blocking calls from multiple reader threads actually proceed concurrently
/// rather than queuing behind one another.
pub(crate) fn shared_runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("failed to start the background tokio runtime for object_store access")
    })
}

/// A [`ReadSource`] backed by any [`object_store::ObjectStore`]. Each
/// `open_reader()` call gets its own independent, window-caching,
/// range-fetching reader ([`BlockingObjectReader`]) so parallel workers can
/// each seek to and read their own byte range without interfering with one
/// another — exactly like `LocalFileSource`/`InMemorySource`, just backed by
/// ranged GET requests instead of local I/O.
#[derive(Debug, Clone)]
pub struct ObjectStoreSource {
    store: Arc<dyn ObjectStore>,
    meta: ObjectMeta,
    stats: Arc<FetchStats>,
    prefetched: Arc<PrefetchCache>,
}

/// Most bytes [`PrefetchCache`] has fetched or is fetching, not yet taken by a reader.
/// Prefetches past it wait their turn.
const MAX_PREFETCH_BYTES: u64 = 256 << 20;
/// Most prefetches [`PrefetchCache`] has started and not yet handed to a reader. Each is
/// at most [`MAX_PARTS`] range requests, so this also bounds requests in flight.
const MAX_PREFETCH_FETCHES: usize = 16;

type Fetch = JoinHandle<IoResult<Vec<u8>>>;

/// Ranges asked for by [`ReadSource::prefetch`], waiting for the
/// [`ReadSource::open_range_reader`] call that takes them. Fetches start in the order asked,
/// while the fetches started and not yet taken stay within `max_fetches` and their bytes
/// within `max_bytes`; the rest wait in a queue and start as readers take ranges. Never evicts: the oldest prefetch is the one
/// about to be read.
struct PrefetchCache {
    max_bytes: u64,
    max_fetches: usize,
    spawn: Box<dyn Fn(Range<u64>) -> Fetch + Send + Sync>,
    state: Mutex<PrefetchState>,
}

#[derive(Default)]
struct PrefetchState {
    started: VecDeque<(Range<u64>, Fetch)>,
    queued: VecDeque<Range<u64>>,
    /// Bytes in `started`.
    held: u64,
}

impl std::fmt::Debug for PrefetchCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = self.lock();
        f.debug_struct("PrefetchCache")
            .field("started", &s.started.len())
            .field("queued", &s.queued.len())
            .field("held", &s.held)
            .finish()
    }
}

fn range_len(r: &Range<u64>) -> u64 {
    r.end - r.start
}

impl PrefetchCache {
    fn new(
        max_bytes: u64,
        max_fetches: usize,
        spawn: impl Fn(Range<u64>) -> Fetch + Send + Sync + 'static,
    ) -> Self {
        Self { max_bytes, max_fetches: max_fetches.max(1), spawn: Box::new(spawn), state: Mutex::default() }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PrefetchState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn insert(&self, range: Range<u64>) {
        let mut s = self.lock();
        if s.started.iter().any(|(r, _)| *r == range) || s.queued.contains(&range) {
            return;
        }
        s.queued.push_back(range);
        self.start_queued(&mut s);
    }

    /// Start queued fetches, in order, while they fit the budget. One always may, so a
    /// range bigger than the budget is still prefetched, alone.
    fn start_queued(&self, s: &mut PrefetchState) {
        while let Some(next) = s.queued.front() {
            let len = range_len(next);
            let full = s.started.len() >= self.max_fetches || s.held + len > self.max_bytes;
            if !s.started.is_empty() && full {
                break;
            }
            let range = s.queued.pop_front().expect("front exists");
            s.held += len;
            let fetch = (self.spawn)(range.clone());
            s.started.push_back((range, fetch));
        }
    }

    /// The fetch for `range`, if one was started. A range still queued is dropped from the
    /// queue: its reader fetches it now.
    fn take(&self, range: &Range<u64>) -> Option<Fetch> {
        let mut s = self.lock();
        s.queued.retain(|r| r != range);
        let fetch = match s.started.iter().position(|(r, _)| r == range) {
            Some(i) => s.started.remove(i).map(|(r, fetch)| {
                s.held -= range_len(&r);
                fetch
            }),
            None => None,
        };
        self.start_queued(&mut s);
        fetch
    }
}

impl Drop for PrefetchCache {
    fn drop(&mut self) {
        let s = self.state.get_mut().unwrap_or_else(|e| e.into_inner());
        for (_, fetch) in s.started.drain(..) {
            fetch.abort();
        }
    }
}

/// Range requests issued and bytes fetched by every reader opened from one
/// [`ObjectStoreSource`] — for measuring how a parser behaves against object
/// storage (each request is a network round trip there).
#[derive(Debug, Default)]
struct FetchStats {
    requests: AtomicUsize,
    bytes: AtomicU64,
}

impl ObjectStoreSource {
    /// Build a source from any `ObjectStore` and object path. Issues one
    /// `HEAD`-equivalent request up front so `len()` — and every reader's
    /// internal chunk-fetch logic — never needs to ask again.
    pub fn new(store: Arc<dyn ObjectStore>, path: impl Into<ObjectPath>) -> IoResult<Self> {
        let path = path.into();
        let meta = shared_runtime()
            .block_on(store.head(&path))
            .map_err(IoError::other)?;
        let stats: Arc<FetchStats> = Arc::default();
        let prefetched = {
            let (store, location, stats) = (store.clone(), meta.location.clone(), stats.clone());
            PrefetchCache::new(MAX_PREFETCH_BYTES, MAX_PREFETCH_FETCHES, move |range| {
                let (store, location, stats) = (store.clone(), location.clone(), stats.clone());
                shared_runtime().spawn(async move {
                    fetch_range_async(&store, &location, range, &stats).await.map(|(b, _)| b)
                })
            })
        };
        Ok(Self {
            store,
            meta,
            stats,
            prefetched: Arc::new(prefetched),
        })
    }

    /// `(range requests, bytes fetched)` so far, across all readers opened
    /// from this source.
    pub fn fetch_stats(&self) -> (usize, u64) {
        (
            self.stats.requests.load(Ordering::Relaxed),
            self.stats.bytes.load(Ordering::Relaxed),
        )
    }

    /// A cloud object addressed by URL — `s3://bucket/key.sas7bdat`,
    /// `gs://bucket/key.sas7bdat`, `az://container/key.sas7bdat`, etc. (see
    /// the module docs for the full scheme list) — configured the same way
    /// Polars' `storage_options` dict is: `options` is parsed by whichever
    /// provider's config-key enum matches the URL's scheme. Anything not in
    /// `options` is resolved as Polars does it — environment variables
    /// (`AWS_*`, `GOOGLE_*`, `AZURE_*`) and, for S3, the shared `~/.aws` files —
    /// so `options` can be empty when those (or an instance/task role) already
    /// provide everything needed.
    pub fn from_url<I, K, V>(url: &str, options: I) -> IoResult<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let (store, path) = parse_cloud_url(url, options)?;
        Self::new(Arc::from(store), path)
    }
}

/// Resolve a `s3://`/`gs://`/`az://`(etc.) URL plus `storage_options`-style
/// config into an `ObjectStore` and the object path within it. Shared by
/// [`ObjectStoreSource::from_url`] (reads) and
/// [`crate::cloud_destination::CloudWriteTarget::from_url`] (writes) — both
/// just wrap the resulting `(store, path)` in whichever type they need.
pub(crate) fn parse_cloud_url<I, K, V>(
    url: &str,
    options: I,
) -> IoResult<(Box<dyn ObjectStore>, ObjectPath)>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let parsed = Url::parse(url)
        .map_err(|e| IoError::new(ErrorKind::InvalidInput, format!("invalid URL {url}: {e}")))?;
    let options: Vec<(String, String)> = options
        .into_iter()
        .map(|(k, v)| (k.as_ref().to_string(), v.into()))
        .collect();
    crate::cloud_config::build_store(&parsed, &options)
}

impl ReadSource for ObjectStoreSource {
    fn open_reader(&self) -> IoResult<Box<dyn ReadSeek>> {
        Ok(Box::new(BlockingObjectReader::new(
            self.store.clone(),
            self.meta.clone(),
            self.stats.clone(),
        )))
    }

    fn len(&self) -> IoResult<u64> {
        // Already known from the `head` call in `new` — no I/O needed.
        Ok(self.meta.size)
    }

    fn open_range_reader(&self, range: Range<u64>) -> IoResult<Box<dyn ReadSeek>> {
        let range = range.start.min(self.meta.size)..range.end.min(self.meta.size);
        let mut reader =
            BlockingObjectReader::new(self.store.clone(), self.meta.clone(), self.stats.clone());
        if range.is_empty() {
            return Ok(Box::new(reader));
        }
        let prefetched = self
            .prefetched
            .take(&range)
            .and_then(|handle| shared_runtime().block_on(handle).ok()?.ok());
        let bytes = match prefetched {
            Some(bytes) => bytes,
            // Not prefetched, or the prefetch failed: fetch it now.
            None => fetch_range(&self.store, &self.meta.location, range.clone(), &self.stats)?.0,
        };
        reader.window_start = range.start;
        reader.window = bytes;
        Ok(Box::new(reader))
    }

    fn prefetch(&self, range: Range<u64>) {
        let range = range.start.min(self.meta.size)..range.end.min(self.meta.size);
        if range.is_empty() {
            return;
        }
        self.prefetched.insert(range);
    }
}

/// Smallest range fetched on a cache miss — a sequential reader pays one
/// request per this many bytes.
const MIN_FETCH: u64 = 1 << 20;
/// Largest range fetched for one miss, however big the caller's read buffer is.
const MAX_FETCH: u64 = 8 << 20;
/// A miss larger than this is split into concurrent range requests of about this
/// size (at most [`MAX_PARTS`]): one connection rarely saturates the link, and a
/// sequential stream (e.g. SPSS bytecode) has nothing else in flight.
const PART_SIZE: u64 = 2 << 20;
const MAX_PARTS: u64 = 4;

/// `std::io::{Read, Seek}` over a cloud object, by blocking on the shared
/// background runtime.
///
/// It keeps one window of bytes. A read inside the window is a copy; a read
/// outside it fetches a single range starting at the current position, sized to
/// the caller's buffer (between [`MIN_FETCH`] and [`MAX_FETCH`]). `seek` only
/// moves the position and never does I/O, so the many small relative seeks that
/// header/label parsers make (e.g. between Stata value-label tables) stay
/// inside the window instead of each costing a network round trip — which is
/// what `object_store`'s own `BufReader` did, since it drops its buffer on any
/// seek.
struct BlockingObjectReader {
    store: Arc<dyn ObjectStore>,
    meta: ObjectMeta,
    pos: u64,
    window_start: u64,
    window: Vec<u8>,
    /// Number of range requests this reader issued (for tests).
    fetches: usize,
    stats: Arc<FetchStats>,
}

impl BlockingObjectReader {
    fn new(store: Arc<dyn ObjectStore>, meta: ObjectMeta, stats: Arc<FetchStats>) -> Self {
        Self {
            store,
            meta,
            pos: 0,
            window_start: 0,
            window: Vec::new(),
            fetches: 0,
            stats,
        }
    }

    fn window_end(&self) -> u64 {
        self.window_start + self.window.len() as u64
    }
}

/// Fetches `range`, as one request if it is small or as up to [`MAX_PARTS`]
/// concurrent requests otherwise, counting them in `stats`. Returns the bytes and the
/// request count.
async fn fetch_range_async(
    store: &Arc<dyn ObjectStore>,
    location: &ObjectPath,
    range: Range<u64>,
    stats: &FetchStats,
) -> IoResult<(Vec<u8>, usize)> {
    let len = range.end - range.start;
    let n_parts = len.div_ceil(PART_SIZE).clamp(1, MAX_PARTS);
    let part_len = len.div_ceil(n_parts);
    let handles: Vec<_> = (0..n_parts)
        .map(|i| {
            let start = range.start + i * part_len;
            let end = (start + part_len).min(range.end);
            let (store, location) = (store.clone(), location.clone());
            tokio::spawn(async move { store.get_range(&location, start..end).await })
        })
        .collect();
    let mut out = Vec::with_capacity(len as usize);
    for h in handles {
        let bytes = h.await.map_err(IoError::other)?.map_err(IoError::other)?;
        out.extend_from_slice(&bytes);
    }
    stats.requests.fetch_add(n_parts as usize, Ordering::Relaxed);
    stats.bytes.fetch_add(out.len() as u64, Ordering::Relaxed);
    Ok((out, n_parts as usize))
}

/// Blocking [`fetch_range_async`].
fn fetch_range(
    store: &Arc<dyn ObjectStore>,
    location: &ObjectPath,
    range: Range<u64>,
    stats: &FetchStats,
) -> IoResult<(Vec<u8>, usize)> {
    shared_runtime().block_on(fetch_range_async(store, location, range, stats))
}

impl Read for BlockingObjectReader {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        if buf.is_empty() || self.pos >= self.meta.size {
            return Ok(0);
        }
        if self.pos < self.window_start || self.pos >= self.window_end() {
            let want = (buf.len() as u64).clamp(MIN_FETCH, MAX_FETCH);
            let end = (self.pos + want).min(self.meta.size);
            let (bytes, requests) =
                fetch_range(&self.store, &self.meta.location, self.pos..end, &self.stats)?;
            self.fetches += requests;
            self.window_start = self.pos;
            self.window = bytes;
            if self.window.is_empty() {
                return Ok(0);
            }
        }
        let off = (self.pos - self.window_start) as usize;
        let n = buf.len().min(self.window.len() - off);
        buf[..n].copy_from_slice(&self.window[off..off + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for BlockingObjectReader {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        let new = match pos {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::End(d) => self.meta.size.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        match new {
            Some(p) => {
                self.pos = p;
                Ok(p)
            }
            None => Err(IoError::new(
                ErrorKind::InvalidInput,
                "invalid seek to a negative or overflowing position",
            )),
        }
    }
}

// `BlockingObjectReader` is only ever handed out as `Box<dyn ReadSeek>`
// (which requires `Send`); all its fields are `Send`, so this is automatic —
// no unsafe impl needed.

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::PutPayload;

    #[test]
    fn object_store_parse_url_opts_splits_bucket_and_key() {
        let (store, path) = object_store::parse_url_opts(
            &Url::parse("s3://my-bucket/path/to/file.sas7bdat").unwrap(),
            std::iter::empty::<(&str, &str)>(),
        )
        .unwrap();
        assert_eq!(path.as_ref(), "path/to/file.sas7bdat");
        drop(store);
    }

    #[test]
    fn from_url_rejects_malformed_url() {
        let err = ObjectStoreSource::from_url("not a url at all", std::iter::empty::<(&str, &str)>())
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn from_url_ignores_unknown_storage_option_key() {
        // `object_store::parse_url_opts` (via its `builder_opts!` macro)
        // silently drops any option key that doesn't parse as that
        // provider's config-key enum, the same forward-compatible behavior
        // Polars' own `storage_options` has (unknown keys don't error) — it
        // does NOT validate key names up front. So an unrecognized key
        // alongside otherwise-valid, fast-failing config still reaches the
        // (unreachable) endpoint rather than failing at parse time.
        let result = ObjectStoreSource::from_url(
            "s3://bucket/key.sas7bdat",
            [
                ("not_a_real_option", "value"),
                ("aws_access_key_id", "id"),
                ("aws_secret_access_key", "secret"),
                ("aws_region", "us-east-1"),
                ("aws_endpoint_url", "http://127.0.0.1:19999"),
                ("aws_allow_http", "true"),
                ("aws_connect_timeout", "1s"),
                ("aws_timeout", "1s"),
            ],
        );
        // Reaches the (fast, local, unreachable) endpoint instead of
        // erroring immediately on the bad key — proves the bad key was
        // ignored rather than rejected.
        if let Err(e) = result {
            assert_ne!(e.kind(), ErrorKind::InvalidInput, "unknown key should be ignored, not rejected");
        }
    }

    /// One test per scheme Polars documents for `storage_options`
    /// (https://docs.pola.rs/user-guide/io/cloud-storage/) — proves each
    /// scheme is recognized and its provider-specific config keys accepted,
    /// without touching the network (these fail at config-parsing or at the
    /// unreachable local port, never at "unsupported scheme"/"unknown key").
    #[test]
    fn from_url_accepts_polars_style_storage_options_for_every_scheme() {
        // Every case points at a nonexistent local port with a short
        // timeout, so a real failed connection attempt (proving scheme +
        // config-key recognition succeeded) doesn't fall back to a slow
        // real-network / retry-backoff path like the earlier AWS IMDS case
        // did when no endpoint override was given.
        let cases: &[(&str, &[(&str, &str)])] = &[
            (
                "s3://bucket/key.sas7bdat",
                &[
                    ("aws_access_key_id", "id"),
                    ("aws_secret_access_key", "secret"),
                    ("aws_region", "us-east-1"),
                    ("aws_endpoint_url", "http://127.0.0.1:19999"),
                    ("aws_allow_http", "true"),
                    ("aws_connect_timeout", "1s"),
                    ("aws_timeout", "1s"),
                ],
            ),
            (
                "gs://bucket/key.sas7bdat",
                &[
                    ("service_account_key", "{}"),
                    ("google_base_url", "http://127.0.0.1:19999"),
                    ("google_skip_signature", "true"),
                    ("connect_timeout", "1s"),
                    ("timeout", "1s"),
                ],
            ),
            (
                "az://container/key.sas7bdat",
                &[
                    ("account_name", "acct"),
                    ("account_key", "a2V5"),
                    ("azure_endpoint", "http://127.0.0.1:19999"),
                    ("azure_allow_http", "true"),
                    ("connect_timeout", "1s"),
                    ("timeout", "1s"),
                ],
            ),
        ];
        for (url, options) in cases {
            let result = ObjectStoreSource::from_url(url, options.iter().copied());
            // Either it got far enough to attempt a connection (Ok, or an
            // Err that isn't InvalidInput), or building itself failed for a
            // reason unrelated to scheme/key recognition (e.g. malformed
            // fake credentials) — what must NOT happen is an
            // ErrorKind::InvalidInput, which is reserved for "couldn't even
            // parse the URL" in `from_url`.
            if let Err(e) = result {
                assert_ne!(e.kind(), ErrorKind::InvalidInput, "scheme/key rejected for {url}");
            }
        }
    }

    /// Exercises the adapter (open_reader/seek/read/len) against an
    /// in-process `object_store::memory::InMemory` backend — no network, no
    /// credentials. `InMemory` implements the same `ObjectStore` trait every
    /// cloud provider does, so this proves the sync/async bridge and the
    /// `ObjectStoreBufReader` wiring are correct; the cloud-specific pieces
    /// (`from_url`) are just `*Builder` configuration on top.
    fn source_with_bytes(bytes: &[u8]) -> ObjectStoreSource {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjectPath::from("test-object.bin");
        shared_runtime()
            .block_on(store.put(&path, PutPayload::from(bytes.to_vec())))
            .expect("put into in-memory object store");
        ObjectStoreSource::new(store, path).expect("head in-memory object")
    }

    #[test]
    fn len_matches_object_size() {
        let bytes = b"hello object store";
        let source = source_with_bytes(bytes);
        assert_eq!(source.len().unwrap(), bytes.len() as u64);
    }

    #[test]
    fn range_reader_reads_the_range_and_beyond_correctly() {
        let bytes: Vec<u8> = (0..5_000_000u32).map(|i| (i % 251) as u8).collect();
        let source = source_with_bytes(&bytes);
        let mut r = source.open_range_reader(1_000_000..3_500_000).unwrap();
        // Inside the range, then past its end (a fetch), then before its start.
        for (at, n) in [(1_200_000u64, 70_000usize), (3_400_000, 300_000), (10, 5)] {
            r.seek(SeekFrom::Start(at)).unwrap();
            let mut buf = vec![0u8; n];
            r.read_exact(&mut buf).unwrap();
            assert_eq!(buf, bytes[at as usize..at as usize + n], "at {at}");
        }
        // A range past the end is cut to the object.
        let mut r = source.open_range_reader(4_900_000..9_000_000).unwrap();
        r.seek(SeekFrom::Start(4_900_000)).unwrap();
        let mut out = Vec::new();
        r.read_to_end(&mut out).unwrap();
        assert_eq!(out, bytes[4_900_000..]);
    }

    #[test]
    fn prefetched_range_is_served_without_another_request() {
        let bytes: Vec<u8> = (0..3_000_000u32).map(|i| (i % 253) as u8).collect();
        let source = source_with_bytes(&bytes);
        source.prefetch(500_000..2_500_000);
        source.prefetch(500_000..2_500_000); // asked twice, fetched once
        let mut r = source.open_range_reader(500_000..2_500_000).unwrap();
        let after_open = source.fetch_stats();
        r.seek(SeekFrom::Start(500_000)).unwrap();
        let mut buf = vec![0u8; 2_000_000];
        r.read_exact(&mut buf).unwrap();
        assert_eq!(buf, bytes[500_000..2_500_000]);
        assert_eq!(source.fetch_stats(), after_open, "reading the range must not fetch");
        assert_eq!(after_open.1, 2_000_000, "the range is fetched exactly once");
        // Taken by the reader: opening it again fetches anew.
        source.open_range_reader(500_000..2_500_000).unwrap();
        assert_eq!(source.fetch_stats().1, 4_000_000);
    }

    #[test]
    fn prefetch_over_budget_waits_and_is_never_dropped() {
        let started = Arc::new(Mutex::new(Vec::new()));
        let cache = {
            let started = started.clone();
            PrefetchCache::new(100, 3, move |range| {
                started.lock().unwrap().push(range);
                shared_runtime().spawn(async { Ok(Vec::new()) })
            })
        };
        let r = |i: u64| i * 40..(i + 1) * 40;
        for i in 0..5 {
            cache.insert(r(i));
        }
        cache.insert(r(4)); // asked twice, queued once
        // 40 + 40 fit in 100; the rest wait.
        assert_eq!(*started.lock().unwrap(), vec![r(0), r(1)]);
        // Taking the oldest frees room for the next in line.
        assert!(cache.take(&r(0)).is_some());
        assert_eq!(*started.lock().unwrap(), vec![r(0), r(1), r(2)]);
        // A queued range whose reader comes first is dropped from the queue, not fetched.
        assert!(cache.take(&r(3)).is_none());
        assert!(cache.take(&r(1)).is_some());
        assert!(cache.take(&r(2)).is_some());
        assert_eq!(*started.lock().unwrap(), vec![r(0), r(1), r(2), r(4)]);
        assert!(cache.take(&r(4)).is_some());
        // A range bigger than the budget is still prefetched when nothing else is.
        cache.insert(0..1_000);
        assert_eq!(started.lock().unwrap().last(), Some(&(0..1_000)));
        assert!(cache.take(&(0..1_000)).is_some());
        // The count limit holds too: three tiny ranges start, the fourth waits.
        let n = started.lock().unwrap().len();
        for i in 0..4 {
            cache.insert(2_000 + i..2_001 + i);
        }
        assert_eq!(started.lock().unwrap().len(), n + 3);
    }

    #[test]
    fn read_reproduces_original_bytes() {
        let bytes = b"the quick brown fox jumps over the lazy dog".to_vec();
        let source = source_with_bytes(&bytes);

        let mut out = Vec::new();
        source
            .open_reader()
            .unwrap()
            .read_to_end(&mut out)
            .unwrap();
        assert_eq!(out, bytes);
    }

    #[test]
    fn independent_readers_seek_independently() {
        let source = source_with_bytes(b"0123456789");

        let mut a = source.open_reader().unwrap();
        let mut b = source.open_reader().unwrap();

        a.seek(SeekFrom::Start(5)).unwrap();
        let mut buf = [0u8; 1];
        // b was opened independently and must still read from offset 0,
        // unaffected by a's seek — the same invariant LocalFileSource and
        // InMemorySource are held to.
        b.read_exact(&mut buf).unwrap();
        assert_eq!(buf[0], b'0');

        let mut buf = [0u8; 1];
        a.read_exact(&mut buf).unwrap();
        assert_eq!(buf[0], b'5');
    }

    /// Proves `ObjectStoreSource` works through a real format reader end to
    /// end, including the parallel path (multiple workers each calling
    /// `open_reader()` concurrently against the shared runtime) — not just
    /// raw byte I/O like the tests above.
    #[test]
    fn sas7bdat_reads_identically_through_object_store_source() {
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/sas/data/data_pandas/test1.sas7bdat");
        if !path.exists() {
            return;
        }
        let bytes = std::fs::read(&path).expect("read fixture bytes");
        let source = source_with_bytes(&bytes);

        let reader = crate::sas::reader::Sas7bdatReader::open_source(Arc::new(source))
            .expect("open_source");
        let expected = crate::sas::reader::Sas7bdatReader::open(&path).expect("open by path");
        let limit = usize::min(200_000, expected.metadata().row_count);

        let df_parallel = reader
            .read()
            .with_limit(limit)
            .finish()
            .expect("parallel read via ObjectStoreSource");
        let df_sequential = reader
            .read()
            .sequential()
            .with_limit(limit)
            .finish()
            .expect("sequential read via ObjectStoreSource");
        let df_path = expected
            .read()
            .with_limit(limit)
            .finish()
            .expect("read by path");

        assert!(
            df_parallel.equals_missing(&df_sequential),
            "parallel and sequential ObjectStoreSource reads diverged"
        );
        assert!(
            df_parallel.equals_missing(&df_path),
            "ObjectStoreSource read diverged from path-backed read"
        );
    }

    #[test]
    fn small_seeks_inside_the_window_do_not_refetch() {
        // 3 MiB object: bigger than MIN_FETCH so a miss is bounded, small enough to
        // keep the test quick. Content is position-dependent so wrong reads show up.
        let data: Vec<u8> = (0..3u32 << 20).map(|i| (i % 251) as u8).collect();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjectPath::from("window.bin");
        shared_runtime()
            .block_on(store.put(&path, PutPayload::from(data.clone())))
            .unwrap();
        let meta = shared_runtime().block_on(store.head(&path)).unwrap();
        let mut r = BlockingObjectReader::new(store, meta, Arc::default());

        // Label-table-like pattern: read a little, skip a few bytes, repeat.
        let mut pos = 100usize;
        r.seek(SeekFrom::Start(pos as u64)).unwrap();
        for _ in 0..1000 {
            let mut b = [0u8; 40];
            r.read_exact(&mut b).unwrap();
            assert_eq!(&b[..], &data[pos..pos + 40]);
            pos += 40;
            r.seek(SeekFrom::Current(3)).unwrap();
            pos += 3;
        }
        assert_eq!(r.fetches, 1, "seeks within the window must not refetch");

        // A jump outside the window refetches once; seeking back inside it is free.
        r.seek(SeekFrom::Start(2 << 20)).unwrap();
        let mut b = [0u8; 8];
        r.read_exact(&mut b).unwrap();
        assert_eq!(&b[..], &data[2 << 20..(2 << 20) + 8]);
        assert_eq!(r.fetches, 2);
        r.seek(SeekFrom::Current(-8)).unwrap();
        r.read_exact(&mut b).unwrap();
        assert_eq!(&b[..], &data[2 << 20..(2 << 20) + 8]);
        assert_eq!(r.fetches, 2);

        // Reading to and past the end, and seeking from the end, behave like a file.
        r.seek(SeekFrom::End(-4)).unwrap();
        let mut tail = Vec::new();
        r.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, &data[data.len() - 4..]);
        assert_eq!(r.read(&mut b).unwrap(), 0);
        assert!(r.seek(SeekFrom::Current(-(1 << 40))).is_err());
    }

    #[test]
    fn large_miss_is_split_into_concurrent_ranges_with_correct_bytes() {
        let data: Vec<u8> = (0..9u32 << 20).map(|i| (i % 253) as u8).collect();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjectPath::from("split.bin");
        shared_runtime()
            .block_on(store.put(&path, PutPayload::from(data.clone())))
            .unwrap();
        let meta = shared_runtime().block_on(store.head(&path)).unwrap();
        let mut r = BlockingObjectReader::new(store, meta, Arc::default());

        // An 8MiB read buffer asks for one 8MiB window, fetched as 4 x 2MiB parts.
        let mut buf = vec![0u8; 8 << 20];
        r.read_exact(&mut buf).unwrap();
        assert_eq!(buf, &data[..8 << 20]);
        assert_eq!(r.fetches, 4);

        // The final 1MiB is a single small request.
        let mut rest = Vec::new();
        r.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, &data[8 << 20..]);
        assert_eq!(r.fetches, 5);
        assert_eq!(r.stats.bytes.load(Ordering::Relaxed), data.len() as u64);
    }
}
