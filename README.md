# AdaptiveRead range-coalescing experiment

This repository tests whether a fixed byte-range coalescing threshold remains
competitive across network conditions and Parquet layouts.

It contains two benchmarks:

1. A synthetic `object_store::coalesce_ranges` screening benchmark.
2. An end-to-end DataFusion/Parquet benchmark using an instrumented
   `ObjectStore` wrapper.

## DataFusion benchmark

The main experiment:

- includes metadata and footer reads in elapsed time and request accounting;
- applies one configurable concurrency limit across all storage requests;
- models a shared aggregate-bandwidth timeline;
- performs an unrecorded warmup for each condition;
- uses a deterministic randomized threshold order;
- runs ten trials by default;
- checks exact query results on every execution;
- tests both an uncompressed stress fixture and a Snappy/dictionary fixture;
- reports outstanding response bytes rather than claiming to measure memory.

Run the full matrix:

```bash
cargo run --release --bin datafusion_screen -- --trials 10 \
  > results/datafusion.csv
```

For a smoke test:

```bash
cargo run --release --bin datafusion_screen -- --quick \
  > results/datafusion-quick.csv
```

The global request limit is configurable:

```bash
cargo run --release --bin datafusion_screen -- \
  --trials 10 --concurrency 10 > results/datafusion.csv
```

Run and export one constructed boundary case:

```bash
cargo run --release --bin datafusion_screen -- \
  --trials 10 \
  --fixture wide_sub_1m_gaps \
  --network low_latency \
  --export-dir cases \
  > results/wide-sub-low-latency.csv
```

Additional names include `wide_super_1m_gaps` and `high_latency_fast`. The
exported files and upload instructions are in [cases/README.md](cases/README.md).

Summarize medians, p10/p90 spread, request-plan stability and whether each
threshold produces the same plan as 1 MiB:

```bash
cargo run --release --bin summarize -- results/datafusion.csv \
  > results/datafusion-summary.csv
```

See [FINDINGS.md](FINDINGS.md) for the current result.

## Real S3 benchmark

Build the optional S3 runner with the `s3` feature. It reads credentials only
from the normal `AWS_*` environment, workload identity or container/instance
role. Do not put credentials in commands, source files or CSV output.

After uploading a generated case, run:

```bash
cargo run --release --features s3 --bin s3_screen -- \
  --bucket YOUR_BUCKET \
  --key adaptive-read/wide-sub-1m-gaps.parquet \
  --region YOUR_REGION \
  --trials 10 \
  --concurrency 10 \
  > results/s3-wide-sub.csv
```

Repeat with `wide-super-1m-gaps.parquet`, then summarize either CSV:

```bash
cargo run --release --bin summarize -- results/s3-wide-sub.csv \
  > results/s3-wide-sub-summary.csv
```

The S3 runner measures real end-to-end query time and logical range calls. Its
request count does not include retries performed internally by the HTTP client.

## Synthetic benchmark

The smaller screening benchmark calls the real
`object_store::coalesce_ranges` implementation against controlled access
patterns. It overlaps request latency, schedules payloads on one aggregate
bandwidth timeline and validates every returned byte.

```bash
cargo run --release -- --quick > results/synthetic-quick.csv
cargo run --release -- --trials 10 > results/synthetic.csv
```

Custom thresholds accept bytes, KiB (`64k`) or MiB (`1m`):

```bash
cargo run --release -- --trials 10 \
  --thresholds 0,64k,256k,1m,2m,4m > results/synthetic.csv
```

## Interpretation rule

An adaptive policy is worth investigating only if broader workloads show all
of the following:

1. Different request plans materially win under different conditions.
2. No reasonable static threshold remains close to the best plans.
3. The advantage is large enough to cover observation and adaptation costs.
4. The result survives validation against a real object-store endpoint.

## Limitations

The default benchmark network remains a controlled simulator. Its global
concurrency, latency and aggregate bandwidth are explicit, but it does not
model every HTTP or S3 behavior. Use the optional S3 runner for actual endpoint
validation. The generated fixtures are controlled boundary cases, not a
representative workload corpus. Peak outstanding response bytes is a
scheduling metric, not measured allocator or resident memory.
