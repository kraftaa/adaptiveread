use async_trait::async_trait;
use bytes::Bytes;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use futures::stream::BoxStream;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
    coalesce_ranges,
};
use std::collections::HashMap;
use std::fmt::{Debug, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use url::Url;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const THRESHOLDS: &[u64] = &[0, 64 * KIB, 256 * KIB, MIB, 2 * MIB, 4 * MIB];
const QUERY: &str = "SELECT SUM(metric_0 + metric_1 + metric_2 + metric_3 + metric_4 + metric_5 + metric_6 + metric_7) FROM cases";

#[derive(Debug)]
struct Config {
    bucket: String,
    key: String,
    region: String,
    trials: usize,
    concurrency: usize,
}

fn parse_args() -> std::result::Result<Config, String> {
    let mut bucket = None;
    let mut key = None;
    let mut region = std::env::var("AWS_REGION")
        .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
        .ok();
    let mut trials = 10;
    let mut concurrency = 10;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--bucket" => bucket = Some(args.next().ok_or("--bucket needs a value")?),
            "--key" => key = Some(args.next().ok_or("--key needs a value")?),
            "--region" => region = Some(args.next().ok_or("--region needs a value")?),
            "--trials" => {
                let value = args.next().ok_or("--trials needs a value")?;
                trials = value
                    .parse()
                    .map_err(|_| format!("invalid trial count: {value}"))?;
            }
            "--concurrency" => {
                let value = args.next().ok_or("--concurrency needs a value")?;
                concurrency = value
                    .parse()
                    .map_err(|_| format!("invalid concurrency: {value}"))?;
            }
            "--quick" => trials = 2,
            "-h" | "--help" => {
                println!(
                    "Usage: s3_screen --bucket NAME --key PATH --region REGION [--trials N] [--concurrency N] [--quick]"
                );
                std::process::exit(0);
            }
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }
    if trials == 0 || concurrency == 0 {
        return Err("trials and concurrency must be positive".into());
    }
    Ok(Config {
        bucket: bucket.ok_or("--bucket is required")?,
        key: key.ok_or("--key is required")?,
        region: region.ok_or("--region is required (or set AWS_REGION)")?,
        trials,
        concurrency,
    })
}

#[derive(Default, Debug)]
struct Stats {
    get_ranges_calls: AtomicU64,
    metadata_requests: AtomicU64,
    range_requests: AtomicU64,
    metadata_transferred: AtomicU64,
    logical_range_bytes: AtomicU64,
    range_transferred: AtomicU64,
    outstanding_response_bytes: AtomicU64,
    peak_outstanding_response_bytes: AtomicU64,
    active_requests: AtomicUsize,
    peak_active_requests: AtomicUsize,
}

struct S3ThresholdStore {
    inner: Arc<dyn ObjectStore>,
    threshold: u64,
    stats: Arc<Stats>,
    permits: Arc<Semaphore>,
}

impl S3ThresholdStore {
    fn new(inner: Arc<dyn ObjectStore>, threshold: u64, concurrency: usize) -> Self {
        Self {
            inner,
            threshold,
            stats: Arc::new(Stats::default()),
            permits: Arc::new(Semaphore::new(concurrency)),
        }
    }

    fn stats(&self) -> Arc<Stats> {
        Arc::clone(&self.stats)
    }
}

impl Debug for S3ThresholdStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3ThresholdStore")
            .field("threshold", &self.threshold)
            .finish_non_exhaustive()
    }
}

impl Display for S3ThresholdStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "s3-threshold-store({})", self.inner)
    }
}

fn begin_request(stats: &Stats, size: u64) {
    let active = stats.active_requests.fetch_add(1, Ordering::Relaxed) + 1;
    stats
        .peak_active_requests
        .fetch_max(active, Ordering::Relaxed);
    let outstanding = stats
        .outstanding_response_bytes
        .fetch_add(size, Ordering::Relaxed)
        + size;
    stats
        .peak_outstanding_response_bytes
        .fetch_max(outstanding, Ordering::Relaxed);
}

fn end_request(stats: &Stats, size: u64) {
    stats
        .outstanding_response_bytes
        .fetch_sub(size, Ordering::Relaxed);
    stats.active_requests.fetch_sub(1, Ordering::Relaxed);
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for S3ThresholdStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("request semaphore closed unexpectedly");
        self.stats.metadata_requests.fetch_add(1, Ordering::Relaxed);
        self.inner
            .get_opts(location, options)
            .await
            .inspect(|result| {
                self.stats
                    .metadata_transferred
                    .fetch_add(result.range.end - result.range.start, Ordering::Relaxed);
            })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.stats.get_ranges_calls.fetch_add(1, Ordering::Relaxed);
        self.stats.logical_range_bytes.fetch_add(
            ranges.iter().map(|range| range.end - range.start).sum(),
            Ordering::Relaxed,
        );
        let inner = Arc::clone(&self.inner);
        let location = location.clone();
        let stats = Arc::clone(&self.stats);
        let permits = Arc::clone(&self.permits);
        coalesce_ranges(
            ranges,
            move |range: Range<u64>| {
                let inner = Arc::clone(&inner);
                let location = location.clone();
                let stats = Arc::clone(&stats);
                let permits = Arc::clone(&permits);
                async move {
                    let _permit = permits
                        .acquire()
                        .await
                        .expect("request semaphore closed unexpectedly");
                    let size = range.end - range.start;
                    stats.range_requests.fetch_add(1, Ordering::Relaxed);
                    stats.range_transferred.fetch_add(size, Ordering::Relaxed);
                    begin_request(&stats, size);
                    let result = inner.get_range(&location, range).await;
                    end_request(&stats, size);
                    result
                }
            },
            self.threshold,
        )
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn threshold_order(seed: usize) -> Vec<u64> {
    let mut values = THRESHOLDS.to_vec();
    let mut state = seed as u64 ^ 0x9e37_79b9_7f4a_7c15;
    for index in (1..values.len()).rev() {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        values.swap(index, state as usize % (index + 1));
    }
    values
}

async fn run_once(
    base: Arc<dyn ObjectStore>,
    bucket: &str,
    key: &str,
    threshold: u64,
    concurrency: usize,
) -> std::result::Result<(Duration, Arc<Stats>, String), Box<dyn std::error::Error>> {
    let store = Arc::new(S3ThresholdStore::new(base, threshold, concurrency));
    let stats = store.stats();
    let context = SessionContext::new();
    context.register_object_store(&Url::parse(&format!("s3://{bucket}"))?, store);
    let started = Instant::now();
    context
        .register_parquet(
            "cases",
            &format!("s3://{bucket}/{key}"),
            ParquetReadOptions::default(),
        )
        .await?;
    let batches = context.sql(QUERY).await?.collect().await?;
    Ok((started.elapsed(), stats, format!("{batches:?}")))
}

fn fixture_name(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

fn print_measurement(
    config: &Config,
    threshold: u64,
    trial: usize,
    elapsed: Duration,
    stats: &Stats,
) {
    let logical = stats.logical_range_bytes.load(Ordering::Relaxed);
    let transferred = stats.range_transferred.load(Ordering::Relaxed);
    let ratio = if logical == 0 {
        1.0
    } else {
        transferred as f64 / logical as f64
    };
    println!(
        "s3_actual,{},wide_projection,{},{},{:.3},{},{},{},{},{},{},{:.4},{},{}",
        fixture_name(&config.key),
        threshold,
        trial,
        elapsed.as_secs_f64() * 1000.0,
        stats.get_ranges_calls.load(Ordering::Relaxed),
        stats.metadata_requests.load(Ordering::Relaxed),
        stats.range_requests.load(Ordering::Relaxed),
        stats.metadata_transferred.load(Ordering::Relaxed),
        logical,
        transferred,
        ratio,
        stats
            .peak_outstanding_response_bytes
            .load(Ordering::Relaxed),
        stats.peak_active_requests.load(Ordering::Relaxed),
    );
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let config = parse_args().map_err(|error| format!("argument error: {error}"))?;
    let base: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::from_env()
            .with_bucket_name(&config.bucket)
            .with_region(&config.region)
            .build()?,
    );
    eprintln!(
        "Testing s3://{}/{} with {} trials and concurrency {}",
        config.bucket, config.key, config.trials, config.concurrency
    );
    println!(
        "network,fixture,query,threshold_bytes,trial,elapsed_ms,get_ranges_calls,metadata_requests,range_requests,metadata_transferred_bytes,logical_range_bytes,range_transferred_bytes,range_overread_ratio,peak_outstanding_response_bytes,peak_active_requests"
    );

    let (_, _, baseline) = run_once(
        Arc::clone(&base),
        &config.bucket,
        &config.key,
        MIB,
        config.concurrency,
    )
    .await?;
    let mut expected = HashMap::new();
    expected.insert("wide_projection", baseline);

    for trial in 1..=config.trials {
        for threshold in threshold_order(trial) {
            let (elapsed, stats, signature) = run_once(
                Arc::clone(&base),
                &config.bucket,
                &config.key,
                threshold,
                config.concurrency,
            )
            .await?;
            if expected.get("wide_projection") != Some(&signature) {
                return Err("query result changed between thresholds".into());
            }
            print_measurement(&config, threshold, trial, elapsed, &stats);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_name_uses_last_key_component() {
        assert_eq!(fixture_name("adaptive-read/file.parquet"), "file.parquet");
    }

    #[test]
    fn threshold_order_is_complete() {
        let mut values = threshold_order(1);
        values.sort_unstable();
        assert_eq!(values, THRESHOLDS);
    }
}
