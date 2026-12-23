use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
    coalesce_ranges,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::collections::HashMap;
use std::fmt::{Debug, Display, Formatter};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use url::Url;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const THRESHOLDS: &[u64] = &[0, 64 * KIB, 256 * KIB, MIB, 2 * MIB, 4 * MIB];

#[derive(Debug)]
struct Config {
    trials: usize,
    concurrency: usize,
    fixture: Option<String>,
    network: Option<String>,
    export_dir: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            trials: 10,
            concurrency: 10,
            fixture: None,
            network: None,
            export_dir: None,
        }
    }
}

fn parse_args() -> std::result::Result<Config, String> {
    let mut config = Config::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--quick" => config.trials = 2,
            "--trials" => {
                let value = args.next().ok_or("--trials needs a value")?;
                config.trials = value
                    .parse()
                    .map_err(|_| format!("invalid trial count: {value}"))?;
            }
            "--concurrency" => {
                let value = args.next().ok_or("--concurrency needs a value")?;
                config.concurrency = value
                    .parse()
                    .map_err(|_| format!("invalid concurrency: {value}"))?;
            }
            "--fixture" => config.fixture = Some(args.next().ok_or("--fixture needs a value")?),
            "--network" => config.network = Some(args.next().ok_or("--network needs a value")?),
            "--export-dir" => {
                config.export_dir = Some(PathBuf::from(
                    args.next().ok_or("--export-dir needs a value")?,
                ));
            }
            "-h" | "--help" => {
                println!(
                    "Usage: datafusion_screen [--quick] [--trials N] [--concurrency N] [--fixture NAME] [--network NAME] [--export-dir PATH]"
                );
                std::process::exit(0);
            }
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }
    if config.trials == 0 || config.concurrency == 0 {
        return Err("trials and concurrency must be positive".into());
    }
    Ok(config)
}

#[derive(Clone, Copy, Debug)]
struct Network {
    name: &'static str,
    latency: Duration,
    bytes_per_second: u64,
}

const NETWORKS: &[Network] = &[
    Network {
        name: "low_latency",
        latency: Duration::from_millis(1),
        bytes_per_second: 500 * MIB,
    },
    Network {
        name: "balanced",
        latency: Duration::from_millis(10),
        bytes_per_second: 100 * MIB,
    },
    Network {
        name: "high_latency",
        latency: Duration::from_millis(50),
        bytes_per_second: 100 * MIB,
    },
    Network {
        name: "high_latency_fast",
        latency: Duration::from_millis(50),
        bytes_per_second: 1024 * MIB,
    },
];

#[derive(Clone, Copy, Debug)]
enum FixtureKind {
    Orders,
    Wide { filler_width: usize },
}

#[derive(Clone, Copy, Debug)]
struct Fixture {
    name: &'static str,
    path: &'static str,
    compression: Compression,
    dictionary: bool,
    kind: FixtureKind,
}

const FIXTURES: &[Fixture] = &[
    Fixture {
        name: "stress_uncompressed",
        path: "stress.parquet",
        compression: Compression::UNCOMPRESSED,
        dictionary: false,
        kind: FixtureKind::Orders,
    },
    Fixture {
        name: "realistic_snappy",
        path: "realistic.parquet",
        compression: Compression::SNAPPY,
        dictionary: true,
        kind: FixtureKind::Orders,
    },
    Fixture {
        name: "wide_sub_1m_gaps",
        path: "wide-sub-1m-gaps.parquet",
        compression: Compression::UNCOMPRESSED,
        dictionary: false,
        kind: FixtureKind::Wide { filler_width: 96 },
    },
    Fixture {
        name: "wide_super_1m_gaps",
        path: "wide-super-1m-gaps.parquet",
        compression: Compression::UNCOMPRESSED,
        dictionary: false,
        kind: FixtureKind::Wide { filler_width: 144 },
    },
];

const ORDER_QUERIES: &[(&str, &str)] = &[
    (
        "selective_aggregate",
        "SELECT SUM(amount) FROM orders WHERE group_id = 7",
    ),
    (
        "mixed_projection",
        "SELECT SUM(amount), SUM(LENGTH(payload)) FROM orders WHERE id % 17 = 0",
    ),
];

const WIDE_QUERIES: &[(&str, &str)] = &[(
    "wide_projection",
    "SELECT SUM(metric_0 + metric_1 + metric_2 + metric_3 + metric_4 + metric_5 + metric_6 + metric_7) FROM cases",
)];

fn queries(fixture: Fixture) -> &'static [(&'static str, &'static str)] {
    match fixture.kind {
        FixtureKind::Orders => ORDER_QUERIES,
        FixtureKind::Wide { .. } => WIDE_QUERIES,
    }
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

#[derive(Debug)]
struct NetworkSimulator {
    network: Network,
    permits: Semaphore,
    // Absolute finish time of the last byte queued on the shared link. Scheduling
    // against one timeline avoids one serialized timer wakeup per request.
    next_transfer_finish: Mutex<Instant>,
}

impl NetworkSimulator {
    fn new(network: Network, concurrency: usize) -> Self {
        Self {
            network,
            permits: Semaphore::new(concurrency),
            next_transfer_finish: Mutex::new(Instant::now()),
        }
    }

    async fn transfer(&self, size: u64, stats: &Stats) {
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("network semaphore closed unexpectedly");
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

        tokio::time::sleep(self.network.latency).await;
        let finish = {
            let mut next = self
                .next_transfer_finish
                .lock()
                .expect("transfer timeline lock poisoned");
            let start = (*next).max(Instant::now());
            let duration =
                Duration::from_secs_f64(size as f64 / self.network.bytes_per_second as f64);
            *next = start + duration;
            *next
        };
        tokio::time::sleep_until(tokio::time::Instant::from_std(finish)).await;

        stats
            .outstanding_response_bytes
            .fetch_sub(size, Ordering::Relaxed);
        stats.active_requests.fetch_sub(1, Ordering::Relaxed);
    }
}

struct ThresholdStore {
    inner: Arc<dyn ObjectStore>,
    threshold: u64,
    stats: Arc<Stats>,
    simulator: Arc<NetworkSimulator>,
}

impl Debug for ThresholdStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThresholdStore")
            .field("threshold", &self.threshold)
            .field("network", &self.simulator.network)
            .finish_non_exhaustive()
    }
}

impl Display for ThresholdStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "threshold-store({})", self.inner)
    }
}

impl ThresholdStore {
    fn new(
        inner: Arc<dyn ObjectStore>,
        threshold: u64,
        network: Network,
        concurrency: usize,
    ) -> Self {
        Self {
            inner,
            threshold,
            stats: Arc::new(Stats::default()),
            simulator: Arc::new(NetworkSimulator::new(network, concurrency)),
        }
    }

    fn stats(&self) -> Arc<Stats> {
        Arc::clone(&self.stats)
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for ThresholdStore {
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
        let result = self.inner.get_opts(location, options).await?;
        let size = result.range.end - result.range.start;
        self.stats.metadata_requests.fetch_add(1, Ordering::Relaxed);
        self.stats
            .metadata_transferred
            .fetch_add(size, Ordering::Relaxed);
        self.simulator.transfer(size, &self.stats).await;
        Ok(result)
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
        let simulator = Arc::clone(&self.simulator);

        coalesce_ranges(
            ranges,
            move |range: Range<u64>| {
                let inner = Arc::clone(&inner);
                let location = location.clone();
                let stats = Arc::clone(&stats);
                let simulator = Arc::clone(&simulator);
                async move {
                    let size = range.end - range.start;
                    stats.range_requests.fetch_add(1, Ordering::Relaxed);
                    stats.range_transferred.fetch_add(size, Ordering::Relaxed);
                    simulator.transfer(size, &stats).await;
                    inner.get_range(&location, range).await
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

fn writer_properties(fixture: Fixture, row_group_size: usize) -> WriterProperties {
    WriterProperties::builder()
        .set_max_row_group_row_count(Some(row_group_size))
        .set_compression(fixture.compression)
        .set_dictionary_enabled(fixture.dictionary)
        .build()
}

fn make_orders_parquet(fixture: Fixture) -> std::result::Result<Bytes, Box<dyn std::error::Error>> {
    const ROWS: usize = 262_144;
    const ROW_GROUP_SIZE: usize = 8_192;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("group_id", DataType::Int32, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("padding", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let ids: Vec<i64> = (0..ROWS as i64).collect();
    let groups: Vec<i32> = (0..ROWS)
        .map(|row| ((row / ROW_GROUP_SIZE) % 16) as i32)
        .collect();
    let amounts: Vec<i64> = (0..ROWS).map(|row| (row % 10_000) as i64).collect();
    let padding: Vec<String> = (0..ROWS)
        .map(|row| format!("{row:016x}").repeat(8))
        .collect();
    let payloads: Vec<String> = (0..ROWS)
        .map(|row| format!("customer-{row:08}-segment-{:02}", row % 97))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int32Array::from(groups)),
            Arc::new(Int64Array::from(amounts)),
            Arc::new(StringArray::from(padding)),
            Arc::new(StringArray::from(payloads)),
        ],
    )?;
    let properties = writer_properties(fixture, ROW_GROUP_SIZE);
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties))?;
    writer.write(&batch)?;
    Ok(Bytes::from(writer.into_inner()?))
}

fn fixed_width_value(row: usize, column: usize, width: usize) -> String {
    let token = format!("{row:016x}{column:02x}");
    let mut value = token.repeat(width.div_ceil(token.len()));
    value.truncate(width);
    value
}

fn make_wide_parquet(
    fixture: Fixture,
    filler_width: usize,
) -> std::result::Result<Bytes, Box<dyn std::error::Error>> {
    const ROWS: usize = 32_768;
    const ROW_GROUP_SIZE: usize = 8_192;
    const METRICS: usize = 8;

    let mut fields = Vec::with_capacity(METRICS * 2 - 1);
    let mut arrays = Vec::<ArrayRef>::with_capacity(METRICS * 2 - 1);
    for column in 0..METRICS {
        fields.push(Field::new(
            format!("metric_{column}"),
            DataType::Int64,
            false,
        ));
        let values: Vec<i64> = (0..ROWS)
            .map(|row| ((row + column) % 10_000) as i64)
            .collect();
        arrays.push(Arc::new(Int64Array::from(values)));
        if column + 1 < METRICS {
            fields.push(Field::new(
                format!("filler_{column}"),
                DataType::Utf8,
                false,
            ));
            let values: Vec<String> = (0..ROWS)
                .map(|row| fixed_width_value(row, column, filler_width))
                .collect();
            arrays.push(Arc::new(StringArray::from(values)));
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
    let properties = writer_properties(fixture, ROW_GROUP_SIZE);
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties))?;
    writer.write(&batch)?;
    Ok(Bytes::from(writer.into_inner()?))
}

fn make_parquet(fixture: Fixture) -> std::result::Result<Bytes, Box<dyn std::error::Error>> {
    match fixture.kind {
        FixtureKind::Orders => make_orders_parquet(fixture),
        FixtureKind::Wide { filler_width } => make_wide_parquet(fixture, filler_width),
    }
}

async fn run_query(
    base: Arc<dyn ObjectStore>,
    fixture: Fixture,
    network: Network,
    threshold: u64,
    concurrency: usize,
    sql: &str,
) -> std::result::Result<(Duration, Arc<Stats>, String), Box<dyn std::error::Error>> {
    let store = Arc::new(ThresholdStore::new(base, threshold, network, concurrency));
    let stats = store.stats();
    let started = Instant::now();
    let context = SessionContext::new();
    context.register_object_store(&Url::parse("bench://bucket")?, store);
    let table_name = match fixture.kind {
        FixtureKind::Orders => "orders",
        FixtureKind::Wide { .. } => "cases",
    };
    context
        .register_parquet(
            table_name,
            &format!("bench://bucket/{}", fixture.path),
            ParquetReadOptions::default(),
        )
        .await?;
    let batches = context.sql(sql).await?.collect().await?;
    let elapsed = started.elapsed();
    Ok((elapsed, stats, format!("{batches:?}")))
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

fn print_measurement(
    fixture: Fixture,
    network: Network,
    query: &str,
    threshold: u64,
    trial: usize,
    elapsed: Duration,
    stats: &Stats,
) {
    let logical = stats.logical_range_bytes.load(Ordering::Relaxed);
    let range_transferred = stats.range_transferred.load(Ordering::Relaxed);
    let ratio = if logical == 0 {
        1.0
    } else {
        range_transferred as f64 / logical as f64
    };
    println!(
        "{},{},{},{},{},{:.3},{},{},{},{},{},{},{:.4},{},{}",
        network.name,
        fixture.name,
        query,
        threshold,
        trial,
        elapsed.as_secs_f64() * 1000.0,
        stats.get_ranges_calls.load(Ordering::Relaxed),
        stats.metadata_requests.load(Ordering::Relaxed),
        stats.range_requests.load(Ordering::Relaxed),
        stats.metadata_transferred.load(Ordering::Relaxed),
        logical,
        range_transferred,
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
    eprintln!(
        "Running {} trials with global concurrency {}",
        config.trials, config.concurrency
    );
    let fixtures: Vec<_> = FIXTURES
        .iter()
        .filter(|fixture| {
            config
                .fixture
                .as_deref()
                .is_none_or(|name| name == fixture.name)
        })
        .collect();
    let networks: Vec<_> = NETWORKS
        .iter()
        .filter(|network| {
            config
                .network
                .as_deref()
                .is_none_or(|name| name == network.name)
        })
        .collect();
    if fixtures.is_empty() {
        return Err(format!("unknown fixture: {:?}", config.fixture).into());
    }
    if networks.is_empty() {
        return Err(format!("unknown network: {:?}", config.network).into());
    }
    if let Some(directory) = &config.export_dir {
        std::fs::create_dir_all(directory)?;
    }
    let memory = Arc::new(InMemory::new());
    for fixture in &fixtures {
        let parquet = make_parquet(**fixture)?;
        eprintln!("Generated {}: {} bytes", fixture.name, parquet.len());
        if let Some(directory) = &config.export_dir {
            std::fs::write(directory.join(fixture.path), &parquet)?;
        }
        memory
            .put(&Path::from(fixture.path), parquet.into())
            .await?;
    }
    if let Some(directory) = &config.export_dir
        && fixtures
            .iter()
            .any(|fixture| matches!(fixture.kind, FixtureKind::Wide { .. }))
    {
        std::fs::write(
            directory.join("wide-query.sql"),
            "SELECT SUM(metric_0 + metric_1 + metric_2 + metric_3 + metric_4 + metric_5 + metric_6 + metric_7) FROM cases;\n",
        )?;
    }
    let base: Arc<dyn ObjectStore> = memory;
    println!(
        "network,fixture,query,threshold_bytes,trial,elapsed_ms,get_ranges_calls,metadata_requests,range_requests,metadata_transferred_bytes,logical_range_bytes,range_transferred_bytes,range_overread_ratio,peak_outstanding_response_bytes,peak_active_requests"
    );
    let mut expected = HashMap::<(&str, &str), String>::new();

    for (fixture_index, fixture) in fixtures.iter().enumerate() {
        for (network_index, network) in networks.iter().enumerate() {
            for (query_index, (query_name, sql)) in queries(**fixture).iter().enumerate() {
                // Warm up global code paths and allocators before recording a policy.
                let (_, _, signature) = run_query(
                    Arc::clone(&base),
                    **fixture,
                    **network,
                    MIB,
                    config.concurrency,
                    sql,
                )
                .await?;
                expected
                    .entry((fixture.name, *query_name))
                    .or_insert(signature);

                for trial in 1..=config.trials {
                    let seed =
                        fixture_index * 10_000 + network_index * 1_000 + query_index * 100 + trial;
                    for threshold in threshold_order(seed) {
                        let (elapsed, stats, signature) = run_query(
                            Arc::clone(&base),
                            **fixture,
                            **network,
                            threshold,
                            config.concurrency,
                            sql,
                        )
                        .await?;
                        if expected.get(&(fixture.name, *query_name)) != Some(&signature) {
                            return Err(format!(
                                "result mismatch for fixture={}, query={query_name}",
                                fixture.name
                            )
                            .into());
                        }
                        print_measurement(
                            **fixture, **network, query_name, threshold, trial, elapsed, &stats,
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn threshold_order_is_deterministic_and_complete() {
        let first = threshold_order(42);
        assert_eq!(first, threshold_order(42));
        let mut sorted = first;
        sorted.sort_unstable();
        assert_eq!(sorted, THRESHOLDS);
    }

    #[tokio::test]
    async fn wrapper_counts_metadata_and_coalesced_ranges() {
        let inner = Arc::new(InMemory::new());
        let path = Path::from("object");
        inner
            .put(&path, Bytes::from_static(b"0123456789abcdefghij").into())
            .await
            .unwrap();
        let network = Network {
            name: "test",
            latency: Duration::ZERO,
            bytes_per_second: MIB,
        };
        let store = ThresholdStore::new(inner, 5, network, 2);
        let _ = store.get_opts(&path, GetOptions::default()).await.unwrap();
        let output = store
            .get_ranges(&path, &[0..2, 5..7, 15..17])
            .await
            .unwrap();
        assert_eq!(
            output,
            vec![
                Bytes::from_static(b"01"),
                Bytes::from_static(b"56"),
                Bytes::from_static(b"fg")
            ]
        );
        assert_eq!(store.stats.metadata_requests.load(Ordering::Relaxed), 1);
        assert_eq!(store.stats.range_requests.load(Ordering::Relaxed), 2);
        assert_eq!(store.stats.logical_range_bytes.load(Ordering::Relaxed), 6);
        assert_eq!(store.stats.range_transferred.load(Ordering::Relaxed), 9);
    }
}
