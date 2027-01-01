# Customer Handover — NovaPay

## Delivered Artifacts
- Compiled C++20 executables: `workflow-server`, `workflow-worker`, `workflow-cli`, `workflow-bench`.
- Versioned PostgreSQL schema (`migrations/001_init.sql`) and invariant audit SQL (`scripts/verify_invariants.sql`).
- NovaPay settlement workflow definition (`workflows/novapay_settlement_v1.json`).
- Vanilla JS operational console served at `http://127.0.0.1:8080/`.
- Reproducible chaos suite (`tests/chaos/run_chaos_suite.sh`) and benchmark report (`docs/reliability-report.md`).

## Operational Comparison (Observed Local Experiments)
- **Manual Recovery Baseline:** Requires operator detection, inspecting stalled rows, verifying whether partial side effects committed, and manually resetting task state.
- **Automated Engine Recovery:** Measured 2.56–3.26 s end-to-end recovery under a 2 s lease timeout across `SIGKILL` crashes with zero manual SQL edits and zero duplicate committed effects.

## Security & Scope Disclosures
This `v0.1.0` deliverable is a localhost-bound reference implementation without enterprise authentication, TLS termination, multi-tenancy, or PostgreSQL HA failover.
