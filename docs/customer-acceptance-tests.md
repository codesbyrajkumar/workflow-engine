# NovaPay Customer Acceptance Tests

All acceptance criteria were verified via automated CTest suites (`debug` and `release`) and the process-level chaos harness (`tests/chaos/run_chaos_suite.sh`).

| Scenario | Mechanism Tested | Measured Outcome |
| :--- | :--- | :--- |
| **A: `SIGKILL` after task claim** | Lease expiry + replacement worker | PASS (`recovery_ms=3051`, 0 dupes) |
| **B: `SIGKILL` mid-activity** | Interrupted execution recovery | PASS (`recovery_ms=3262`, 0 dupes) |
| **C: `SIGKILL` before DB commit** | Uncommitted tx rollback + retry | PASS (`recovery_ms=3151`, 0 dupes) |
| **D: `SIGKILL` after DB commit** | Post-commit crash without duplicate step | PASS (`recovery_ms=2557`, 0 dupes) |
| **E: `SIGSTOP`/`SIGCONT` fencing** | Stale worker commit rejection | PASS (`stale_rejected=1`, 0 dupes) |
| **F: Concurrent workers** | 12 workflows across 3 OS processes | PASS (`completed=12`, 0 dupes) |
| **G: Deterministic replay** | Read-only reducer + digest match | PASS (`verified=18/18`) |
| **H: API server restart** | Control-plane restart durability | PASS (`status=COMPLETED`) |
| **I: Retry exhaustion** | Bounded backoff + DLQ routing | PASS (`dlq=1`, `status=FAILED`) |
