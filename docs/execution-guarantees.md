# Execution Guarantees & Boundaries

| Guarantee | Engine Behavior |
| :--- | :--- |
| **At-Least-Once Execution** | Tasks abandoned by crashed or paused workers are reclaimed after lease expiration and executed again until completion or retry exhaustion. |
| **Exactly-Once Committed Effects (Simulated DB)** | Enforced for PostgreSQL-backed activities via a single transaction combining row locks, fencing token checks, `idempotency_records` PK, and business table `UNIQUE` constraints. |
| **Idempotent Processing** | Logical side-effect keys use `workflow_id:step_id:execution_index` (excluding attempt number), remaining invariant across retries. |
| **Deterministic Replay** | Replaying `(definition_version, initial_input, ordered_events)` inside a `READ ONLY` transaction produces identical logical state and deterministic 128-bit digest without touching side-effect tables or wall-clock time. |

## Explicit Non-Claims
- **No Arbitrary External Exactly-Once Execution:** External HTTP APIs or payment gateways cannot be made exactly-once unless the downstream system supports idempotency keys or transactional deduplication.
- **Not Tamper-Proof Storage:** Application-level append-only history does not prevent a database superuser from modifying rows directly.
- **Single-Node PostgreSQL:** No replication, automatic failover, or multi-region consensus (Raft/Paxos) is implemented in `v0.1.0`.
