# S3 validation cases

The generated Parquet binaries are intentionally excluded from Git history.
Generate both locally from the committed source:

```bash
cargo run --release --bin datafusion_screen -- \
  --quick --fixture wide_sub_1m_gaps --network low_latency \
  --export-dir cases > /tmp/wide-sub-screen.csv

cargo run --release --bin datafusion_screen -- \
  --quick --fixture wide_super_1m_gaps --network high_latency_fast \
  --export-dir cases > /tmp/wide-super-screen.csv

shasum -a 256 -c cases/SHA256SUMS
```

The resulting files are controlled counterexamples for byte-range coalescing:

- `wide-sub-1m-gaps.parquet` (about 24 MiB) has eight requested `metric_*`
  columns separated by seven unrequested string columns whose Parquet chunks
  are below the 1 MiB coalescing threshold. A 1 MiB policy chain-merges each
  row group and over-reads heavily.
- `wide-super-1m-gaps.parquet` (about 34 MiB) uses wider unrequested columns
  whose chunks are above 1 MiB but below 2 MiB. A 1 MiB policy leaves the
  metric chunks separate, while 2–4 MiB merges each row group.

Both files contain the same eight metric columns. Register either file as table
`cases` and run:

```sql
SELECT SUM(
  metric_0 + metric_1 + metric_2 + metric_3 +
  metric_4 + metric_5 + metric_6 + metric_7
)
FROM cases;
```

Example upload commands:

```bash
aws s3 cp cases/wide-sub-1m-gaps.parquet \
  s3://YOUR_BUCKET/adaptive-read/wide-sub-1m-gaps.parquet

aws s3 cp cases/wide-super-1m-gaps.parquet \
  s3://YOUR_BUCKET/adaptive-read/wide-super-1m-gaps.parquet
```

Run the real S3 threshold sweep after upload:

```bash
cargo run --release --features s3 --bin s3_screen -- \
  --bucket YOUR_BUCKET \
  --key adaptive-read/wide-sub-1m-gaps.parquet \
  --region YOUR_REGION \
  --trials 10 > results/s3-wide-sub.csv

cargo run --release --features s3 --bin s3_screen -- \
  --bucket YOUR_BUCKET \
  --key adaptive-read/wide-super-1m-gaps.parquet \
  --region YOUR_REGION \
  --trials 10 > results/s3-wide-super.csv
```

Credentials must be supplied through the normal AWS environment or workload
identity. Never add keys to this repository or paste them into the command.

The files contain generated numeric and filler data only—no credentials or
private data.

For a useful comparison, run each threshold at least ten times with a fresh
DataFusion context, rotate threshold order, keep concurrency fixed, and record
range requests, bytes, median, p10 and p90 latency. Test from the same region as
the bucket and from a higher-latency location if available.
