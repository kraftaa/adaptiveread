# Corrected findings

## Decision

**Proceed to real S3 validation, but do not build a RangePilot library yet.**
The corrected representative fixtures show that 1 MiB is competitive, while
two controlled wide-column cases demonstrate opposite failures exceeding the
predeclared 20% screening threshold.

This establishes that the mechanism can matter materially. It does not yet
establish that normal production workloads need adaptation.

## Methodology

The baseline corrected DataFusion benchmark contains 720 recorded executions:

- two fixtures: uncompressed/no-dictionary stress data and Snappy/dictionary
  data;
- two SQL queries;
- three latency/bandwidth conditions;
- six thresholds;
- ten repetitions per configuration.

Every condition receives an unrecorded warmup. Threshold order is
deterministically shuffled per repetition. One ten-request semaphore limits
all metadata and range requests across concurrent DataFusion calls. Metadata
reads are delayed, counted and included in the end-to-end timer. Every query
result is checked for exact equality.

All 72 policy/condition combinations produced a stable request plan across
their ten repetitions.

Two additional constructed cases were run for ten repetitions each with the
same warmup, order randomization, concurrency and correctness checks.

## Balanced-network results

Median latency for the mixed-projection query:

| Fixture and plan | Thresholds | Requests | Range transfer | Median latency |
| --- | --- | ---: | ---: | ---: |
| Stress: exact | `0` | 97 | 1.00× | 1134.6 ms |
| Stress: moderate | `64 KiB`–`1 MiB` | 65 | 1.08× | 1131.9–1135.9 ms |
| Stress: aggressive | `2 MiB`–`4 MiB` | 33 | 3.72× | 1466.0–1466.2 ms |
| Snappy: exact | `0` | 97 | 1.00× | 383.2 ms |
| Snappy: conservative | `64 KiB` | 65 | 1.0003× | 344.4 ms |
| Snappy: merged | `256 KiB`–`4 MiB` | 33 | 1.65× | 340.2–345.2 ms |

For the stress fixture, 2 MiB crosses a large uncompressed column gap and is
clearly harmful. For the compressed fixture, that gap is smaller: 256 KiB and
larger thresholds produce the same 33-request plan, and the latency saved by
fewer high-latency requests offsets the additional bytes.

The 1 MiB default chooses the moderate plan for the stress fixture and the
merged plan for the compressed fixture. It therefore lands in the competitive
plan class in both cases without adaptation.

The selective aggregate always produced three range requests, so its I/O plan
was threshold-insensitive. Small latency differences among its thresholds are
ordinary execution variation, not policy effects.

## Constructed counterexamples

The wide fixtures request eight small metric columns while skipping seven
large string columns between them.

| Case | Comparison | 1 MiB median | Better median | Improvement |
| --- | --- | ---: | ---: | ---: |
| Gaps below 1 MiB, low latency | `1 MiB` vs `256 KiB` | 167.2 ms | 127.9 ms | 23.5% |
| Gaps above 1 MiB, high latency/fast bandwidth | `1 MiB` vs `4 MiB` | 461.9 ms | 333.3 ms | 27.8% |

In the first case, 1 MiB chain-merges each row group: range requests fall from
33 to 5, but transfer rises from 2.62 MB to 25.56 MB (9.75×). The extra bytes
dominate on the low-latency link.

In the second case, 1 MiB leaves 33 range requests because the gaps are
slightly too large. A 2–4 MiB policy produces 5 requests and transfers 36.57 MB
(13.95×), but avoiding repeated 50 ms request waves wins on the simulated
1 GiB/s link.

This is the sought conflict: a smaller threshold wins materially in one
environment and a larger threshold wins materially in another. A static 1 MiB
policy cannot select both plans.

## Network sensitivity

The qualitative plan ordering is stable:

- On the stress fixture, the 2–4 MiB plan is harmful at low, balanced and high
  latency because it transfers 3.72× the requested bytes.
- On the compressed fixture, the 33-request plan is competitive at low latency
  and increasingly valuable as request latency rises.
- The 1 MiB plan remains competitive in every tested condition.

Raw measurements are in [results/datafusion.csv](results/datafusion.csv), and
the median/p10/p90 summary is in
[results/datafusion-summary.csv](results/datafusion-summary.csv).

## What this does and does not establish

The experiment establishes that DataFusion reaches the controllable
`get_ranges` hook and that compression/layout can change the range-coalescing
boundary. It does not establish production S3 performance, a universal
threshold, cost savings or measured memory consumption.

The counterexamples are available in [cases](cases/README.md). The next
decision gate is to reproduce them against a real S3-compatible endpoint while
capturing actual requests and bytes. Only then should we collect independent
workload traces or begin an adaptive policy.
