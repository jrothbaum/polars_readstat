//! Reading a SAS file from object storage with simulated S3 latency and per-connection
//! bandwidth: the reader as of 0.26 (1 MB fetches, nothing ahead), the reader with range
//! fetches and prefetch, and downloading the whole file first. Not a test; run with
//!
//! ```text
//! BENCH_FILE=path.sas7bdat cargo test --release --features cloud \
//!     --test cloud_prefetch_bench -- --ignored --nocapture
//! ```
//!
//! `BENCH_LATENCY_MS` (default 25) is the wait before each request's first byte and
//! `BENCH_MBPS` (default 80) one connection's bandwidth: roughly S3 from EC2 in-region.
//! There is no cap on total bandwidth, as an instance's network would impose.
//!
//! `BENCH_URL=s3://bucket/key.sas7bdat` instead reads a real object (credentials and
//! region from the `AWS_*` variables), comparing the two readers only.
#![cfg(feature = "cloud")]

use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use polars_readstat_rs::{InMemorySource, ObjectStoreSource, ReadSeek, ReadSource, Sas7bdatReader};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The source without the range hints: readers behave as in 0.26.
struct NoHints(ObjectStoreSource);

impl ReadSource for NoHints {
    fn open_reader(&self) -> std::io::Result<Box<dyn ReadSeek>> {
        self.0.open_reader()
    }
    fn len(&self) -> std::io::Result<u64> {
        self.0.len()
    }
}

fn env_or(name: &str, default: f64) -> f64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn read(source: Arc<dyn ReadSource>, threads: usize) -> (usize, Duration) {
    let t = Instant::now();
    let reader = Sas7bdatReader::open_source(source).unwrap();
    let df = reader.read().with_n_threads(threads).finish().unwrap();
    (df.height(), t.elapsed())
}

#[test]
#[ignore]
fn real_s3_prefetch_bench() {
    let Ok(url) = std::env::var("BENCH_URL") else {
        eprintln!("set BENCH_URL");
        return;
    };
    let threads_list: Vec<usize> = std::env::var("BENCH_THREADS")
        .unwrap_or_else(|_| "8".into())
        .split(',')
        .map(|t| t.parse().unwrap())
        .collect();
    let no_opts: [(&str, &str); 0] = [];
    for &threads in &threads_list {
        let old = ObjectStoreSource::from_url(&url, no_opts).unwrap();
        let (old_rows, old_t) = read(Arc::new(NoHints(old.clone())), threads);
        let new = ObjectStoreSource::from_url(&url, no_opts).unwrap();
        let (new_rows, new_t) = read(Arc::new(new.clone()), threads);
        assert_eq!(old_rows, new_rows);
        let len = new.len().unwrap() as f64;
        let rate = |t: Duration| len / 1e6 / t.as_secs_f64();
        eprintln!(
            "{url} threads {threads}: 0.26 reader {:.2}s ({:.0} MB/s, {} requests) | \
             prefetch {:.2}s ({:.0} MB/s, {} requests)",
            old_t.as_secs_f64(),
            rate(old_t),
            old.fetch_stats().0,
            new_t.as_secs_f64(),
            rate(new_t),
            new.fetch_stats().0,
        );
    }
}

#[test]
#[ignore]
fn cloud_prefetch_bench() {
    let Ok(file) = std::env::var("BENCH_FILE") else {
        eprintln!("set BENCH_FILE");
        return;
    };
    let latency = Duration::from_secs_f64(env_or("BENCH_LATENCY_MS", 25.0) / 1000.0);
    let mbps = env_or("BENCH_MBPS", 80.0);
    let threads_list: Vec<usize> = std::env::var("BENCH_THREADS")
        .unwrap_or_else(|_| "4,8".into())
        .split(',')
        .map(|t| t.parse().unwrap())
        .collect();

    let bytes = std::fs::read(&file).unwrap();
    let size = bytes.len() as u64;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let inner = InMemory::new();
    let path = ObjectPath::from("bench.sas7bdat");
    rt.block_on(inner.put(&path, PutPayload::from(bytes.clone()))).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
        inner,
        ThrottleConfig {
            wait_get_per_call: latency,
            wait_get_per_byte: Duration::from_secs_f64(1.0 / (mbps * 1e6)),
            ..Default::default()
        },
    ));
    let local: Arc<dyn ReadSource> = Arc::new(InMemorySource::new(bytes));
    eprintln!(
        "{file}: {:.0} MB, latency {latency:?}, {mbps} MB/s per connection",
        size as f64 / 1e6
    );

    for &threads in &threads_list {
        let (rows, local_t) = read(local.clone(), threads);

        // Download first: 8 MB parts, 10 at a time (the AWS CLI's defaults), then read.
        let t = Instant::now();
        rt.block_on(async {
            let part = 8u64 << 20;
            let starts: Vec<u64> = (0..size).step_by(part as usize).collect();
            for wave in starts.chunks(10) {
                let handles: Vec<_> = wave
                    .iter()
                    .map(|&s| {
                        let (store, path) = (store.clone(), path.clone());
                        tokio::spawn(async move {
                            store.get_range(&path, s..(s + part).min(size)).await
                        })
                    })
                    .collect();
                for h in handles {
                    h.await.unwrap().unwrap();
                }
            }
        });
        let download = t.elapsed();

        let cloud = || ObjectStoreSource::new(store.clone(), path.clone()).unwrap();
        let old = cloud();
        let (old_rows, old_t) = read(Arc::new(NoHints(old.clone())), threads);
        let new = cloud();
        let (new_rows, new_t) = read(Arc::new(new.clone()), threads);
        assert_eq!((old_rows, new_rows), (rows, rows));

        let mb = |s: &ObjectStoreSource| s.fetch_stats().1 as f64 / 1e6;
        eprintln!(
            "threads {threads}: local {:.2}s | download {:.2}s + local = {:.2}s | \
             0.26 reader {:.2}s ({} requests, {:.0} MB) | prefetch {:.2}s ({} requests, {:.0} MB)",
            local_t.as_secs_f64(),
            download.as_secs_f64(),
            (download + local_t).as_secs_f64(),
            old_t.as_secs_f64(),
            old.fetch_stats().0,
            mb(&old),
            new_t.as_secs_f64(),
            new.fetch_stats().0,
            mb(&new),
        );
    }
}
