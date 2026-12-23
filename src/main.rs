use bytes::Bytes;
use object_store::coalesce_ranges;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const DEFAULT_THRESHOLDS: &[u64] = &[0, 16 * KIB, 64 * KIB, 256 * KIB, MIB, 4 * MIB, 16 * MIB];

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
];

#[derive(Clone, Debug)]
struct Workload {
    name: &'static str,
    ranges: Vec<Range<u64>>,
}

#[derive(Default)]
struct Counters {
    requests: AtomicU64,
    transferred: AtomicU64,
    outstanding_response_bytes: AtomicU64,
    peak_outstanding_response_bytes: AtomicU64,
    in_flight_requests: AtomicUsize,
    peak_in_flight_requests: AtomicUsize,
}

#[derive(Debug)]
struct Measurement {
    network: &'static str,
    workload: &'static str,
    threshold: u64,
    trial: usize,
    elapsed: Duration,
    requests: u64,
    requested_bytes: u64,
    transferred_bytes: u64,
    peak_outstanding_response_bytes: u64,
    peak_in_flight_requests: usize,
}

impl Measurement {
    fn csv_header() -> &'static str {
        "network,workload,threshold_bytes,trial,elapsed_ms,requests,requested_bytes,transferred_bytes,overread_bytes,overread_ratio,peak_outstanding_response_bytes,peak_in_flight_requests"
    }

    fn csv_row(&self) -> String {
        let overread = self.transferred_bytes.saturating_sub(self.requested_bytes);
        let ratio = self.transferred_bytes as f64 / self.requested_bytes as f64;
        format!(
            "{},{},{},{},{:.3},{},{},{},{},{:.4},{},{}",
            self.network,
            self.workload,
            self.threshold,
            self.trial,
            self.elapsed.as_secs_f64() * 1000.0,
            self.requests,
            self.requested_bytes,
            self.transferred_bytes,
            overread,
            ratio,
            self.peak_outstanding_response_bytes,
            self.peak_in_flight_requests,
        )
    }
}

#[derive(Debug)]
struct Config {
    trials: usize,
    thresholds: Vec<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            trials: 10,
            thresholds: DEFAULT_THRESHOLDS.to_vec(),
        }
    }
}

impl fmt::Display for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "trials={}, thresholds={:?}",
            self.trials, self.thresholds
        )
    }
}

fn parse_args() -> Result<Config, String> {
    let mut config = Config::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--quick" => config.trials = 1,
            "--trials" => {
                let value = args.next().ok_or("--trials needs a value")?;
                config.trials = value
                    .parse()
                    .map_err(|_| format!("invalid trial count: {value}"))?;
                if config.trials == 0 {
                    return Err("trial count must be positive".into());
                }
            }
            "--thresholds" => {
                let value = args.next().ok_or("--thresholds needs a value")?;
                config.thresholds = value
                    .split(',')
                    .map(parse_size)
                    .collect::<Result<Vec<_>, _>>()?;
                if config.thresholds.is_empty() {
                    return Err("at least one threshold is required".into());
                }
            }
            "-h" | "--help" => {
                println!(
                    "Usage: adaptive-read-experiment [--quick] [--trials N] [--thresholds 0,64k,1m]\n\nOutputs one CSV row per trial to stdout. Diagnostics go to stderr."
                );
                std::process::exit(0);
            }
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }
    Ok(config)
}

fn parse_size(value: &str) -> Result<u64, String> {
    let normalized = value.trim().to_ascii_lowercase();
    let (number, multiplier) = if let Some(number) = normalized.strip_suffix("kib") {
        (number, KIB)
    } else if let Some(number) = normalized.strip_suffix('k') {
        (number, KIB)
    } else if let Some(number) = normalized.strip_suffix("mib") {
        (number, MIB)
    } else if let Some(number) = normalized.strip_suffix('m') {
        (number, MIB)
    } else {
        (normalized.as_str(), 1)
    };
    number
        .parse::<u64>()
        .map(|n| n * multiplier)
        .map_err(|_| format!("invalid size: {value}"))
}

fn workloads() -> Vec<Workload> {
    vec![
        Workload {
            name: "clustered_64k_gaps",
            ranges: regular_ranges(24, 32 * KIB, 64 * KIB),
        },
        Workload {
            name: "medium_512k_gaps",
            ranges: regular_ranges(24, 32 * KIB, 512 * KIB),
        },
        Workload {
            name: "sparse_2m_gaps",
            ranges: regular_ranges(24, 32 * KIB, 2 * MIB),
        },
        Workload {
            name: "mixed",
            ranges: mixed_ranges(),
        },
    ]
}

fn regular_ranges(count: usize, size: u64, gap: u64) -> Vec<Range<u64>> {
    (0..count)
        .map(|index| {
            let start = index as u64 * (size + gap);
            start..start + size
        })
        .collect()
}

fn mixed_ranges() -> Vec<Range<u64>> {
    let gaps = [
        8 * KIB,
        64 * KIB,
        2 * MIB,
        256 * KIB,
        4 * MIB,
        16 * KIB,
        MIB,
    ];
    let mut cursor = 0;
    (0..28)
        .map(|index| {
            let size = (16 + (index % 4) * 16) as u64 * KIB;
            let start = cursor;
            cursor += size + gaps[index % gaps.len()];
            start..start + size
        })
        .collect()
}

fn update_peak_u64(peak: &AtomicU64, candidate: u64) {
    peak.fetch_max(candidate, Ordering::Relaxed);
}

fn update_peak_usize(peak: &AtomicUsize, candidate: usize) {
    peak.fetch_max(candidate, Ordering::Relaxed);
}

fn threshold_order(thresholds: &[u64], seed: usize) -> Vec<u64> {
    let mut values = thresholds.to_vec();
    let mut state = seed as u64 ^ 0x9e37_79b9_7f4a_7c15;
    for index in (1..values.len()).rev() {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        values.swap(index, state as usize % (index + 1));
    }
    values
}

fn deterministic_bytes(range: &Range<u64>) -> Bytes {
    let bytes: Vec<u8> = range
        .clone()
        .map(|offset| ((offset.wrapping_mul(31).wrapping_add(7)) % 251) as u8)
        .collect();
    Bytes::from(bytes)
}

async fn run_once(
    network: Network,
    workload: &Workload,
    threshold: u64,
    trial: usize,
) -> Result<Measurement, String> {
    let counters = Arc::new(Counters::default());
    // Transfers share one simulated link. Request latency can overlap, while payload
    // transmission is serialized at the configured aggregate bandwidth.
    let next_transfer_finish = Arc::new(Mutex::new(Instant::now()));
    let requested_bytes = workload.ranges.iter().map(|r| r.end - r.start).sum();
    let started = Instant::now();

    let output = coalesce_ranges::<_, String, _>(
        &workload.ranges,
        {
            let counters = Arc::clone(&counters);
            move |range: Range<u64>| {
                let counters = Arc::clone(&counters);
                let next_transfer_finish = Arc::clone(&next_transfer_finish);
                async move {
                    let size = range.end - range.start;
                    counters.requests.fetch_add(1, Ordering::Relaxed);
                    counters.transferred.fetch_add(size, Ordering::Relaxed);
                    let bytes_now = counters
                        .outstanding_response_bytes
                        .fetch_add(size, Ordering::Relaxed)
                        + size;
                    let requests_now =
                        counters.in_flight_requests.fetch_add(1, Ordering::Relaxed) + 1;
                    update_peak_u64(&counters.peak_outstanding_response_bytes, bytes_now);
                    update_peak_usize(&counters.peak_in_flight_requests, requests_now);

                    tokio::time::sleep(network.latency).await;
                    let finish = {
                        let mut next = next_transfer_finish
                            .lock()
                            .expect("transfer timeline lock poisoned");
                        let start = (*next).max(Instant::now());
                        *next = start
                            + Duration::from_secs_f64(
                                size as f64 / network.bytes_per_second as f64,
                            );
                        *next
                    };
                    tokio::time::sleep_until(tokio::time::Instant::from_std(finish)).await;
                    let bytes = deterministic_bytes(&range);

                    counters
                        .outstanding_response_bytes
                        .fetch_sub(size, Ordering::Relaxed);
                    counters.in_flight_requests.fetch_sub(1, Ordering::Relaxed);
                    Ok(bytes)
                }
            }
        },
        threshold,
    )
    .await
    .map_err(|error| format!("fetch failed: {error}"))?;

    let elapsed = started.elapsed();
    if output.len() != workload.ranges.len() {
        return Err(format!(
            "wrong result count: expected {}, got {}",
            workload.ranges.len(),
            output.len()
        ));
    }
    for ((range, actual), index) in workload.ranges.iter().zip(&output).zip(0..) {
        let expected = deterministic_bytes(range);
        if *actual != expected {
            return Err(format!(
                "byte validation failed for range {index}: {range:?}"
            ));
        }
    }

    Ok(Measurement {
        network: network.name,
        workload: workload.name,
        threshold,
        trial,
        elapsed,
        requests: counters.requests.load(Ordering::Relaxed),
        requested_bytes,
        transferred_bytes: counters.transferred.load(Ordering::Relaxed),
        peak_outstanding_response_bytes: counters
            .peak_outstanding_response_bytes
            .load(Ordering::Relaxed),
        peak_in_flight_requests: counters.peak_in_flight_requests.load(Ordering::Relaxed),
    })
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let config = parse_args().unwrap_or_else(|error| {
        eprintln!("error: {error}");
        std::process::exit(2);
    });
    eprintln!("Running {config}");
    println!("{}", Measurement::csv_header());

    for (network_index, network) in NETWORKS.iter().enumerate() {
        for (workload_index, workload) in workloads().into_iter().enumerate() {
            // Discard a warmup so the first recorded threshold does not absorb
            // runtime and allocator cold-start costs.
            if let Err(error) = run_once(*network, &workload, config.thresholds[0], 0).await {
                eprintln!(
                    "warmup failed: network={}, workload={}: {error}",
                    network.name, workload.name
                );
                std::process::exit(1);
            }
            for trial in 1..=config.trials {
                let seed = network_index * 1_000 + workload_index * 100 + trial;
                for threshold in threshold_order(&config.thresholds, seed) {
                    match run_once(*network, &workload, threshold, trial).await {
                        Ok(measurement) => println!("{}", measurement.csv_row()),
                        Err(error) => {
                            eprintln!(
                                "error: network={}, workload={}, threshold={threshold}, trial={trial}: {error}",
                                network.name, workload.name
                            );
                            std::process::exit(1);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sizes() {
        assert_eq!(parse_size("0").unwrap(), 0);
        assert_eq!(parse_size("64k").unwrap(), 64 * KIB);
        assert_eq!(parse_size("1MiB").unwrap(), MIB);
    }

    #[tokio::test]
    async fn validates_and_records_coalescing() {
        let workload = Workload {
            name: "test",
            ranges: vec![0..10, 20..30, 100..110],
        };
        let network = Network {
            name: "test",
            latency: Duration::ZERO,
            bytes_per_second: MIB,
        };
        let measurement = run_once(network, &workload, 10, 1).await.unwrap();
        assert_eq!(measurement.requests, 2);
        assert_eq!(measurement.requested_bytes, 30);
        assert_eq!(measurement.transferred_bytes, 40);
    }

    #[test]
    fn regular_workload_has_expected_shape() {
        let ranges = regular_ranges(3, 10, 5);
        assert_eq!(ranges, vec![0..10, 15..25, 30..40]);
    }

    #[test]
    fn threshold_order_is_deterministic_and_complete() {
        let thresholds = [0, 10, 20, 30];
        let first = threshold_order(&thresholds, 42);
        assert_eq!(first, threshold_order(&thresholds, 42));
        let mut sorted = first;
        sorted.sort_unstable();
        assert_eq!(sorted, thresholds);
    }
}
