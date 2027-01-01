# Workflow Engine — Durable Distributed Execution Engine

**Execute. Persist. Recover.**

[![CI](https://github.com/codesbyrajkumar/workflow-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/codesbyrajkumar/workflow-engine/actions/workflows/ci.yml)
[![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus)](https://en.cppreference.com/w/cpp/20)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-ACID-336791?logo=postgresql)](https://www.postgresql.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A lightweight, durable distributed workflow execution engine built from scratch in **C++20** and **PostgreSQL**—inspired by Temporal and Cadence, without external workflow frameworks, Redis, Kafka, or Kubernetes.

Workflow Engine persists every state transition, event, task lease, fencing token, and simulated ledger write in PostgreSQL so business workflows survive hard worker crashes (`SIGKILL`), process pauses (`SIGSTOP`/`SIGCONT`), and API server restarts with **zero duplicate committed database side effects**.

---

## Table of Contents

1. [System Architecture](#system-architecture)
2. [Database Schema](#database-schema)
3. [Execution Guarantees](#execution-guarantees)
4. [Deterministic Replay](#deterministic-replay)
5. [Worker Leases & Fencing Tokens](#worker-leases--fencing-tokens)
6. [Transactional Idempotency](#transactional-idempotency)
7. [Installation & PostgreSQL Setup](#installation--postgresql-setup)
8. [Example Workflow Definition](#example-workflow-definition)
9. [CLI Documentation](#cli-documentation)
10. [REST API Documentation](#rest-api-documentation)
11. [Fault Injection & Chaos Demonstration](#fault-injection--chaos-demonstration)
12. [Measured Test, Reliability & Benchmark Results](#measured-test-reliability--benchmark-results)
13. [FDE Customer Case Study (NovaPay)](#fde-customer-case-study-novapay)
14. [GitHub Actions CI](#github-actions-ci)
15. [Known Limitations & Roadmap](#known-limitations--roadmap)
16. [License](#license)

---

## System Architecture

PostgreSQL is the single authoritative source of durable execution state. No in-memory queues are relied upon for task delivery.

```mermaid
flowchart LR
    CLI[workflow-cli / REST API / Dashboard] --> REG[Workflow Definition Registry]
    REG --> ORCH[Workflow Orchestrator & State Machine]
    ORCH --> ES[Event Sourcing Store]
    ORCH --> Q[(PostgreSQL Durable Task Queue)]
    Q -->|FOR UPDATE SKIP LOCKED| W1[workflow-worker Process 1]
    Q -->|FOR UPDATE SKIP LOCKED| W2[workflow-worker Process 2]
    W1 -->|Dedicated Heartbeat Thread| LEASE[Lease & Fencing Validator]
    W2 -->|Dedicated Heartbeat Thread| LEASE
    LEASE -->|Single Fenced ACID Tx| LEDGER[(Idempotency & Simulated Ledger)]
    REC[RecoveryManager Sweeper] -->|Reclaim Expired Leases| Q
    ES -->|READ ONLY Tx| REP[Deterministic Replay Engine]
```

### Repository Layout

```text
workflow-engine/
├── CMakeLists.txt
├── CMakePresets.json
├── include/workflow/       # core, database, engine, events, replay, scheduler, activities, recovery, worker, metrics, api
├── src/                    # C++20 implementations
├── app/                    # workflow-server, workflow-worker, workflow-cli
├── migrations/             # 001_init.sql (versioned schema)
├── workflows/              # novapay_settlement_v1.json
├── frontend/               # Vanilla HTML/CSS/JS monitoring console
├── tests/                  # unit, integration, and process-level chaos suite
├── benchmarks/             # workflow-bench (Release throughput & latency harness)
├── scripts/                # verify_invariants.sql
├── docs/                   # FDE customer case study & architecture documentation
└── .github/workflows/      # ci.yml
```

---

## Database Schema

All schema changes are applied transactionally through `Migrator` and tracked in `schema_migrations`.

```mermaid
erDiagram
    workflow_definitions ||--o{ workflow_instances : defines
    workflow_instances ||--o{ workflow_events : appends
    workflow_instances ||--o{ workflow_tasks : schedules
    workflow_tasks ||--o{ activity_attempts : audits
    workflow_tasks ||--o| activity_results : stores
    workflow_tasks ||--o| idempotency_records : deduplicates
    workflow_tasks ||--o| dead_letter_tasks : dead_letters
    workflow_instances ||--o{ side_effects : commits
    workflow_instances ||--o| fund_reservations : reserves
    workflow_instances ||--o| payment_settlements : settles
    workflow_instances ||--o| invoices : issues
```

Key database invariants enforced directly in PostgreSQL:
* `workflow_definitions`: immutable `(name, version)` primary key + `definition_hash`.
* `workflow_events`: append-only log with `UNIQUE (workflow_id, seq_no)`.
* `workflow_tasks`: `UNIQUE (workflow_id, step_id, execution_index)`, monotonic `fencing_token`, and partial indexes on claimable (`PENDING`, `RETRY_SCHEDULED`) and leased (`LEASED`, `RUNNING`) rows.
* `idempotency_records` & simulated settlement ledger (`fund_reservations`, `payment_settlements`, `invoices`): `UNIQUE (idempotency_key)` and `UNIQUE (transaction_ref)`.

---

## Execution Guarantees

| Guarantee | Engine Behavior |
| :--- | :--- |
| **At-Least-Once Execution** | Tasks abandoned by crashed or paused workers are reclaimed after lease expiration and executed again until completion or retry exhaustion. |
| **Exactly-Once Committed Effects (Simulated DB)** | Enforced strictly for PostgreSQL-backed simulated business activities inside a single ACID transaction combining row locks, fencing token checks, `idempotency_records`, and ledger `UNIQUE` constraints. |
| **Idempotent Processing** | Logical side-effect keys (`workflow_id:step_id:execution_index`) exclude attempt numbers and remain invariant across retries. |
| **Deterministic Replay** | Replaying `(definition_version, initial_input, ordered_events)` inside a `READ ONLY` transaction produces identical logical state and canonical digest with zero side effects. |
| **Explicit Non-Claims** | Does **not** claim exactly-once execution of arbitrary external HTTP/payment APIs lacking downstream idempotency, does **not** claim cryptographically tamper-proof storage against a DB superuser, and does **not** provide multi-node PostgreSQL HA/failover. |

---

## Deterministic Replay

`ReplayEngine::replay_pure` is a pure C++20 state reducer invoked inside a PostgreSQL `READ ONLY` transaction (`ReplayEngine::replay_from_db`):

1. Loads the immutable `workflow_definitions` version bound to the instance, the recorded `input_json`, and the ordered `workflow_events` stream (`ORDER BY seq_no ASC`).
2. Reduces each event sequentially while validating contiguous `seq_no`, matching `definition_version`, valid step IDs, and legal state transitions.
3. Never re-executes completed activities, never reads wall-clock time, never calls RNG, and never mutates business side-effect tables.
4. Serializes reconstructed state with deterministic key ordering (`std::map` / canonical JSON) and computes a portable 128-bit digest (`FNV1a-128-dual` with SplitMix64 finalization—never `std::hash`), comparing it against `workflow_instances.state_digest` to detect replay divergence.

---

## Worker Leases & Fencing Tokens

```mermaid
sequenceDiagram
    participant WA as Worker A (Stalled)
    participant PG as PostgreSQL
    participant REC as Recovery Sweeper
    participant WB as Worker B (Healthy)

    WA->>PG: Claim task (FOR UPDATE SKIP LOCKED) -> attempt=1, token=1
    Note over WA: SIGSTOP (process paused, heartbeats stop)
    REC->>PG: Lease expired (DB NOW()) -> append LEASE_EXPIRED, set RETRY_SCHEDULED
    WB->>PG: Claim task -> attempt=2, token=2
    WB->>PG: Fenced ACID Commit (token=2) -> side effect + idempotency + next step
    Note over WA: SIGCONT (Worker A resumes)
    WA->>PG: Attempt commit with stale token=1
    PG-->>WA: REJECTED (STALE_REJECTED, 0 duplicate effects)
```

* **Atomic Claiming:** Workers claim tasks using `SELECT ... FOR UPDATE OF t SKIP LOCKED`, incrementing `attempt` and `fencing_token` and setting `lease_expires_at = NOW() + lease_seconds` using PostgreSQL database time (eliminating worker clock skew).
* **Dedicated Heartbeat Thread:** Each worker spawns a `std::jthread` with its own `libpqxx` connection to renew `lease_expires_at` periodically conditioned on `(task_id, lease_owner, fencing_token, lease_expires_at > NOW())`.
* **Stale Commit Rejection:** Any worker that pauses or loses its lease fails the fencing gate inside the commit transaction and is logged as `STALE_REJECTED` in `activity_attempts`.

---

## Transactional Idempotency

Activity computation runs outside database locks. When an activity finishes, `WorkerNode::commit_activity_success` executes a single PostgreSQL transaction:

1. Locks `workflow_instances` (`FOR UPDATE`) and confirms `status = 'RUNNING'`.
2. Locks `workflow_tasks` (`FOR UPDATE`) and verifies `lease_owner`, `fencing_token`, active task status, and `lease_expires_at > NOW()`.
3. Checks `idempotency_records` for `workflow_id:step_id:execution_index`.
4. Applies the simulated business side effect (`fund_reservations`, `payment_settlements`, `invoices`, `side_effects`).
5. Inserts `activity_results` and `idempotency_records`.
6. Marks the task `COMPLETED`, appends `ACTIVITY_COMPLETED`, schedules the next logical step (or `WORKFLOW_COMPLETED`), updates `workflow_instances.state_digest`, and commits.

A crash **before** commit rolls back the entire transaction cleanly; a crash **after** commit leaves the next step already persisted in `PENDING` so replacement workers continue without duplicating the completed step.

---

## Installation & PostgreSQL Setup

### 1. System Dependencies (Debian 13 / Ubuntu 24.04)

```bash
sudo apt-get update
sudo apt-get install -y --no-install-recommends \
  g++ cmake ninja-build pkg-config git curl \
  postgresql postgresql-client \
  libpqxx-dev libpq-dev nlohmann-json3-dev libcpp-httplib-dev
```

### 2. PostgreSQL Role & Databases

```bash
sudo service postgresql start
pg_isready -h 127.0.0.1 -p 5432

sudo -u postgres psql -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE workflow_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'workflow_dev_pass';
SQL

sudo -u postgres createdb -O workflow_app workflow_engine
sudo -u postgres createdb -O workflow_app workflow_engine_test
```

### 3. Environment Configuration

```bash
cp .env.example .env
# Update WORKFLOW_DB_URL and WORKFLOW_TEST_DB_URL in .env
set -a && source .env && set +a
```

### 4. Build & Verify (Debug & Release)

```bash
cmake --preset debug && cmake --build --preset debug && ctest --preset debug --output-on-failure
cmake --preset release && cmake --build --preset release && ctest --preset release --output-on-failure
```

---

## Example Workflow Definition

`workflows/novapay_settlement_v1.json`:

```json
{
  "name": "payment_settlement",
  "version": 1,
  "steps": [
    {
      "id": "validate_payment",
      "activity": "validate_payment",
      "max_attempts": 3,
      "initial_backoff_ms": 250,
      "max_backoff_ms": 5000,
      "timeout_seconds": 30
    },
    {
      "id": "reserve_funds",
      "activity": "reserve_funds",
      "max_attempts": 3,
      "initial_backoff_ms": 250,
      "max_backoff_ms": 5000,
      "timeout_seconds": 30
    },
    {
      "id": "settle_payment",
      "activity": "settle_payment",
      "max_attempts": 5,
      "initial_backoff_ms": 500,
      "max_backoff_ms": 10000,
      "timeout_seconds": 30
    },
    {
      "id": "generate_invoice",
      "activity": "generate_invoice",
      "max_attempts": 3,
      "initial_backoff_ms": 250,
      "max_backoff_ms": 5000,
      "timeout_seconds": 30
    }
  ]
}
```

---

## CLI Documentation

```bash
./build/release/workflow-cli migrate
./build/release/workflow-cli register --file workflows/novapay_settlement_v1.json
./build/release/workflow-cli start --name payment_settlement --version 1 \
  --input '{"transaction_ref":"NP-DEMO-001","account_id":"ACC-001","amount_paise":250000}'
./build/release/workflow-cli status --id <WORKFLOW_UUID>
./build/release/workflow-cli history --id <WORKFLOW_UUID>
./build/release/workflow-cli replay --id <WORKFLOW_UUID>
./build/release/workflow-cli workers
./build/release/workflow-cli tasks --workflow-id <WORKFLOW_UUID>
./build/release/workflow-cli cancel --id <WORKFLOW_UUID> --reason "Operator stop"
./build/release/workflow-cli recover
./build/release/workflow-cli metrics
```

Running independent workers and the API server:

```bash
./build/release/workflow-server --host 127.0.0.1 --port 8080 &
./build/release/workflow-worker --id worker-1 &
./build/release/workflow-worker --id worker-2 &
```

Open the lightweight vanilla JS monitoring dashboard at `http://127.0.0.1:8080/`.

---

## REST API Documentation

Bound to `127.0.0.1` by default with a 1 MB request payload limit.

| Category | Method & Endpoint | Description |
| :--- | :--- | :--- |
| **System** | `GET /health` | Liveness check |
| | `GET /ready` | PostgreSQL connectivity readiness check |
| | `GET /metrics` | Live workflow, task, worker, recovery, and duplicate-effect metrics |
| **Definitions** | `POST /definitions` | Validate and register an immutable versioned workflow definition |
| | `GET /definitions` | List all registered workflow definitions |
| | `GET /definitions/{name}` | List versions of a workflow definition |
| **Workflows** | `POST /workflows` | Start a new workflow instance |
| | `GET /workflows` | List recent workflow instances (`?limit=N`) |
| | `GET /workflows/{id}` | Fetch workflow instance projection and digest |
| | `GET /workflows/{id}/history` | Fetch ordered append-only event history |
| | `GET /workflows/{id}/tasks` | Fetch tasks and fencing tokens for a workflow |
| | `GET /workflows/{id}/result` | Fetch terminal result or last error |
| | `POST /workflows/{id}/replay` | Run read-only deterministic replay and digest verification |
| | `POST /workflows/{id}/cancel` | Cooperatively cancel a running workflow |
| **Workers & Tasks** | `GET /workers` / `GET /workers/{id}` | Inspect registered worker processes and heartbeats |
| | `GET /tasks` / `GET /tasks/{id}` | Inspect durable task queue entries |
| | `GET /dead-letter` | Inspect dead-lettered tasks after retry exhaustion |

---

## Fault Injection & Chaos Demonstration

`workflow-worker` supports test-only deterministic failpoints (`after_claim`, `during_activity`, `before_commit_tx`, `after_side_effect_before_commit`, `after_commit`) coordinated via environment variables and Linux signals (`SIGKILL`, `SIGSTOP`, `SIGCONT`).

Run the full 9-scenario process-level chaos suite and SQL invariant audit:

```bash
./tests/chaos/run_chaos_suite.sh
```

Run the Release benchmark matrix (`100` workflows across `1, 2, 4, 8` workers and `1,000` workflows at `4` workers):

```bash
./build/release/workflow-bench
```

---

## Measured Test, Reliability & Benchmark Results

All numbers below were measured directly on **Debian GNU/Linux 13 (trixie) WSL2**, **AMD Ryzen 5 3450U (4 logical CPUs exposed to WSL2)**, **4.8 GiB Linux RAM**, **GCC 14.2.0 (C++20, Release `-O3`)**, local PostgreSQL, with **259 MB** total project + build disk usage.

### Automated CTest Results

* **Debug build (`ctest --preset debug`):** `6/6` passed in `2.66 s` (`db_foundation`, `phase2_unit`, `phase2_integration`, `phase3_worker`, `phase4_recovery`, `phase5_api`).
* **Release build (`ctest --preset release`):** `6/6` passed in `2.46 s`.

### Process-Level Chaos & Reliability Report (`tests/chaos/run_chaos_suite.sh`)

| Scenario | Fault Injected | Measured Result |
| :--- | :--- | :--- |
| **A: Crash after claim** | `SIGKILL` immediately after task claim | **PASS** — recovered & completed in `3,051 ms` |
| **B: Crash during activity** | `SIGKILL` mid-step | **PASS** — recovered & completed in `3,262 ms` |
| **C: Crash before DB commit** | `SIGKILL` after ledger writes, before `COMMIT` | **PASS** — rolled back & recovered in `3,151 ms` (1 committed effect) |
| **D: Crash after DB commit** | `SIGKILL` immediately after `COMMIT` | **PASS** — resumed at next step in `2,557 ms` (0 duplicates) |
| **E: Stale worker fencing** | `SIGSTOP` Worker A -> lease expiry -> Worker B commits -> `SIGCONT` Worker A | **PASS** — `stale_rejected=1`, 0 duplicate effects |
| **F: Concurrent workers** | 12 workflows across 3 independent OS worker processes | **PASS** — `12/12` completed |
| **G: Deterministic replay** | Read-only replay of all completed workflows | **PASS** — `18/18` (`100%`) digest match |
| **H: Server restart** | `SIGTERM` API server -> worker completes -> restart API server | **PASS** — `status=COMPLETED` |
| **I: Retry exhaustion** | Deterministic failing activity (`max_attempts=2`) | **PASS** — `status=FAILED`, `dlq=1` |

* **Aggregate Reliability Totals:** 19 submitted workflows (18 completed, 1 expected DLQ failure), 4 `LEASE_EXPIRED` recovery events, 5 `RETRY_SCHEDULED` events, 1/1 stale commit rejection, **0 duplicate committed effects**, and **0 violations** across all 7 SQL invariant checks in `scripts/verify_invariants.sql`.

### Release Benchmarks (`workflow-bench`)

| Workflows | Workers | Wall Time (s) | Workflows/s | Activities/s | P50 Latency (ms) | P95 Latency (ms) | P99 Latency (ms) | Replay (100 wf) | Duplicate Effects | Peak RSS (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 1 | 31.97 | 3.13 | 12.51 | 27,125.85 | 29,656.95 | 29,961.96 | 547.30 ms (100/100) | 0 | 13.27 |
| 100 | 2 | 17.97 | 5.56 | 22.26 | 14,807.53 | 16,008.53 | 16,102.99 | 697.55 ms (100/100) | 0 | 13.27 |
| 100 | 4 | 11.07 | 9.03 | 36.14 | 8,146.60 | 8,241.05 | 8,306.39 | 426.59 ms (100/100) | 0 | 13.27 |
| 100 | 8 | 8.81 | 11.35 | 45.42 | 5,310.49 | 5,694.61 | 5,711.43 | 404.85 ms (100/100) | 0 | 13.27 |
| 1,000 | 4 | 140.54 | 7.12 | 28.46 | 107,516.35 | 112,316.42 | 113,153.58 | 451.70 ms (100/100) | 0 | 13.27 |

*Throughput scaled **3.63x** from 1 to 8 workers on 100 workflows; 500/500 sampled replays matched persisted digests with 0 duplicate committed effects.*

---

## FDE Customer Case Study (NovaPay)

Full Forward Deployed Engineering documentation for the fictional fintech customer **NovaPay** (payment settlement crash recovery) is included under `docs/`:

* [Customer Requirements](docs/customer-requirements.md)
* [Solution Architecture](docs/solution-architecture.md)
* [Workflow Integration](docs/workflow-integration.md)
* [Execution Guarantees](docs/execution-guarantees.md)
* [Database Design](docs/database-design.md)
* [Failure Recovery & Fencing](docs/failure-recovery.md)
* [Customer Acceptance Tests](docs/customer-acceptance-tests.md)
* [Reliability & Benchmark Report](docs/reliability-report.md)
* [Deployment Runbook](docs/deployment-runbook.md)
* [Customer Handover](docs/customer-handover.md)
* [Production Roadmap](docs/production-roadmap.md)

---

## GitHub Actions CI

`.github/workflows/ci.yml` spins up a PostgreSQL 16 service container on `ubuntu-24.04` on every push and pull request, builds both `debug` and `release` presets with Ninja, runs all CTest suites, and executes the full process-level `run_chaos_suite.sh` verification.

---

## Known Limitations & Roadmap

### Excluded from `v0.1.0`
* Distributed consensus (Raft/Paxos) and multi-region deployment.
* PostgreSQL replication, automatic failover, and connection pooling (PgBouncer).
* Enterprise authentication/authorization (OIDC/mTLS), TLS termination, and multi-tenant isolation.
* Arbitrary external exactly-once execution or untrusted user-supplied executable workflows.
* Real financial rails or production payment processing.

### Future Extensions
* **v0.2.0:** Transactional outbox dispatcher with idempotent consumer, durable PostgreSQL timers, and human-in-the-loop approval endpoints.
* **v0.3.0:** Conditional branching, DAG execution, and bounded C++ thread pool concurrency inside workers.
* **v0.4.0:** Connection pooling, Prometheus metrics exposition, and mTLS/JWT API security.

---

## License

MIT License — see [LICENSE](LICENSE).
