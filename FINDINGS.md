# AdaptiveRead findings

## Decision

**Defer building an adaptive policy.** The S3 tests show that a fixed 1 MiB
threshold can over-read badly, and that the runtime penalty of the same read
plan varies substantially between clients. A fixed 256 KiB threshold selected
the lower-byte plan on both tested fixtures. The larger plan's initial timing
advantage on the cloud-hosted client disappeared in a 30-round follow-up.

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

## Constructed cases on simulated networks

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

The two simulated conditions favor opposite read plans. Both improvements
exceeded the 20% screening threshold, so these fixtures were carried forward
to the S3 experiment.

## Network sensitivity

The qualitative plan ordering is stable:

- On the stress fixture, the 2–4 MiB plan is harmful at low, balanced and high
  latency because it transfers 3.72× the requested bytes.
- On the compressed fixture, the 33-request plan is competitive at low latency
  and increasingly valuable as request latency rises.
- The 1 MiB plan remains competitive across the simulated conditions for these
  two baseline fixtures.

Raw measurements are in [results/datafusion.csv](results/datafusion.csv), and
the median/p10/p90 summary is in
[results/datafusion-summary.csv](results/datafusion-summary.csv).

## S3 measurements

The S3 runner queried the same generated Parquet objects from a Mac and a
cloud-hosted Jupyter pod. The table shows recorded end-to-end median query
times after warmup. Each sweep checked query results across all thresholds.
Range counts are logical reads and exclude HTTP retries. The pod follow-up
held the object, query, and concurrency fixed.

| Client and fixture | Concurrency | Rounds per threshold | 1 MiB median | Alternative median |
| --- | ---: | ---: | ---: | ---: |
| Mac, gaps below 1 MiB | 10 | 10 | 6,104.2 ms | 1,385.5 ms at 256 KiB |
| Mac, gaps above 1 MiB | 10 | 10 | 1,117.0 ms | 9,096.5 ms at 4 MiB |
| Mac, gaps above 1 MiB | 1 | 10 | 4,315.9 ms | 10,820.2 ms at 4 MiB |
| Jupyter pod, gaps above 1 MiB | 10 | 10 | 154.4 ms | 143.4 ms at 4 MiB |
| Jupyter pod, gaps above 1 MiB, follow-up | 10 | 30 | 144.2 ms | 147.0 ms at 4 MiB |

On the sub-1 MiB fixture, lowering the threshold to 256 KiB increased range
reads from 5 to 33, cut range bytes from 25.56 MB to 2.62 MB, and reduced the
Mac median by 77%. It won all ten rounds.

On the super-1 MiB fixture, raising the threshold to 4 MiB cut range reads
from 33 to 5 and raised range bytes from 2.62 MB to 36.57 MB. At concurrency
10 this plan was about 8.1× slower on the Mac. In the pod pilot, it led by
11 ms at the median and won 6 of 10 rounds. In the 30-round follow-up, it
trailed by 2.8 ms at the median and won 11 of 30 rounds. The 1 MiB p10–p90
interval was 136.7–158.1 ms, and the 4 MiB interval was 138.5–161.6 ms.

## Scope and next decision

The S3 experiments confirm that merging can save requests at the cost of
substantial extra transfer, and that the latency penalty for a given read
plan can vary by client environment. The client comparison changes the full
execution environment, so it cannot isolate network latency, bandwidth, or
compute as the cause. The generated fixtures probe specific layout boundaries;
the results do not establish a general production default.

A larger threshold should show a repeatable, material end-to-end benefit on
independent workloads before implementing adaptation. Compare any candidate
against fixed thresholds and account for extra transfer and policy overhead.
The [fixture guide](cases/README.md) describes how to reproduce the workloads.
