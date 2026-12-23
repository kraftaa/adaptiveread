# Screening results

- `screening.csv` and `screening-3.csv` are historical synthetic screening runs
  from the first prototype.
- `datafusion.csv` is the corrected 10-trial DataFusion/Parquet matrix.
- `datafusion-summary.csv` contains medians, p10/p90 spread, plan stability and
  equivalence to the 1 MiB request plan.
- `wide-sub-low-latency.csv` and its summary contain the ten-trial constructed
  case where 1 MiB over-merges.
- `wide-super-high-latency-fast.csv` and its summary contain the ten-trial
  constructed case where 1 MiB under-merges.

The DataFusion results use real DataFusion and Parquet execution over a
controlled simulated link. They are not S3 measurements and should not be
presented as production performance claims.
