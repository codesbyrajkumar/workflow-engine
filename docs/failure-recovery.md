# Failure Recovery & Fencing Design

## Lease & Heartbeat Lifecycle
- Workers claim tasks with `FOR UPDATE OF t SKIP LOCKED`, incrementing `attempt` and `fencing_token`, and setting `lease_expires_at = NOW() + lease_seconds` using PostgreSQL database time.
- During activity execution, a dedicated `std::jthread` with its own PostgreSQL connection renews the lease every `heartbeat_ms` conditioned on `(task_id, lease_owner, fencing_token, lease_expires_at > NOW())`.

## Crash & Stall Handling
- **Pre-Commit Crash (`SIGKILL`):** PostgreSQL automatically rolls back the uncommitted transaction; once the lease expires, `RecoveryManager` appends `LEASE_EXPIRED` and transitions the task to `RETRY_SCHEDULED`.
- **Post-Commit Crash (`SIGKILL`):** The task is already `COMPLETED` and the next logical step is already persisted in `PENDING`, so replacement workers resume at step `N+1` with zero duplicate side effects.
- **Paused Worker (`SIGSTOP`/`SIGCONT`):** Lease expires while paused; Worker B claims with `fencing_token = N+1`. When Worker A resumes and attempts to commit with token `N`, PostgreSQL rejects it inside the commit transaction and marks Worker A's attempt `STALE_REJECTED`.
