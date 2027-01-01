# Solution Architecture

## Architectural Principles
- **PostgreSQL as Single Authoritative Store:** Workflow instances, append-only event history, task queue state, worker leases, fencing tokens, idempotency records, and simulated settlement tables reside in one ACID database.
- **No In-Memory Durable Queues:** Workers poll PostgreSQL directly using `SELECT ... FOR UPDATE SKIP LOCKED`, eliminating broker synchronization hazards.
- **Compute Outside, Commit Inside:** Activity logic executes outside database transactions; all validation, side-effect writes, event appends, and next-step scheduling execute atomically in a single fenced transaction.

## Core Subsystems
1. **Control Plane (`workflow-cli`, `workflow-server`, `frontend/`):** Registers immutable definitions, starts/cancels instances, serves read-only replay and live metrics.
2. **Engine (`DefinitionRegistry`, `WorkflowOrchestrator`, `StateMachine`):** Validates allowlisted workflows and enforces legal state transitions under row locks.
3. **Event Sourcing & Replay (`EventStore`, `ReplayEngine`):** Appends monotonically sequenced events (`UNIQUE(workflow_id, seq_no)`) and verifies canonical state digests via a pure read-only reducer.
4. **Execution Plane (`TaskQueue`, `WorkerNode`, `ActivityRegistry`):** Independent OS processes claiming tasks, renewing leases via dedicated heartbeat threads, and applying fenced commits.
5. **Recovery Plane (`RecoveryManager`):** Reclaims expired leases safely across concurrent sweepers, reschedules bounded retries, and dead-letters exhausted tasks.
