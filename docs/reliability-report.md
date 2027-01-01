# Reliability & Benchmark Report

## Test Environment
- **CPU:** AMD Ryzen 5 3450U (4 logical cores exposed to WSL2)
- **RAM:** 4.8 GiB Linux environment (16 GB physical host)
- **OS & Compiler:** Debian 13 (trixie), GCC 14.2.0, C++20, Release (`-O3`)
- **Database:** Local PostgreSQL (`127.0.0.1:5432`)
- **Disk Footprint:** 259 MB total (`~/workflow-engine` including Debug & Release builds)

## Chaos Suite Results (`reports/reliability_report.json`)
- **Submitted Workflows:** 19 (18 settlement workflows + 1 deterministic retry-exhaustion workflow)
- **Completed / Failed:** 18 completed, 1 failed & dead-lettered (expected)
- **Injected Process Faults:** 4 `SIGKILL` crashes + 1 `SIGSTOP`/`SIGCONT` stall + 1 API server restart
- **Recovery Events (`LEASE_EXPIRED`):** 4
- **Retry Events (`RETRY_SCHEDULED`):** 5
- **Stale Commit Rejections:** 1 / 1 (100%)
- **Duplicate Committed Effects:** 0
- **Deterministic Replay Consistency:** 18 / 18 (100%)
- **SQL Invariant Violations (`scripts/verify_invariants.sql`):** 0 across all 7 checks
- **Measured Crash Recovery Time (2s lease):** 2,557 ms – 3,262 ms (median ~3,101 ms)

## Release Benchmark Results (`reports/benchmarks.csv`)

| Workflows | Workers | Wall Time (s) | Workflows/s | Activities/s | P50 (ms) | P95 (ms) | P99 (ms) | Replay (100 wf) | Dup Effects | Peak RSS (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 1 | 31.97 | 3.13 | 12.51 | 27,125.85 | 29,656.95 | 29,961.96 | 547.30 ms (100/100) | 0 | 13.27 |
| 100 | 2 | 17.97 | 5.56 | 22.26 | 14,807.53 | 16,008.53 | 16,102.99 | 697.55 ms (100/100) | 0 | 13.27 |
| 100 | 4 | 11.07 | 9.03 | 36.14 | 8,146.60 | 8,241.05 | 8,306.39 | 426.59 ms (100/100) | 0 | 13.27 |
| 100 | 8 | 8.81 | 11.35 | 45.42 | 5,310.49 | 5,694.61 | 5,711.43 | 404.85 ms (100/100) | 0 | 13.27 |
| 1,000 | 4 | 140.54 | 7.12 | 28.46 | 107,516.35 | 112,316.42 | 113,153.58 | 451.70 ms (100/100) | 0 | 13.27 |

*Note: Finite testing verifies these invariants on executed workloads and does not constitute a formal mathematical proof of universal correctness.*
