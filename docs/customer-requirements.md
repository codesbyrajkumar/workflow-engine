# Customer Requirements — NovaPay Payment Settlement

## Customer Profile
- **Organization:** NovaPay (fictional fintech payment processor)
- **Operational Problem:** Background settlement workers crash or stall under load, leaving payment workflows stuck in intermediate states, requiring manual database intervention, and risking duplicate fund reservations, settlements, or invoices.

## Functional & Reliability Requirements
1. **Durable Orchestration:** Multi-step settlement (`validate_payment` -> `reserve_funds` -> `settle_payment` -> `generate_invoice`) must survive independent worker crashes and API server restarts without manual database edits.
2. **Zero Duplicate Committed Effects:** Simulated financial ledger writes (`fund_reservations`, `payment_settlements`, `invoices`) must commit at most once per logical workflow step, even under retries or worker pauses.
3. **Stale Worker Fencing:** Paused or zombie workers resuming after lease expiration must be rejected before committing side effects.
4. **Inspectable Audit History & Deterministic Replay:** Every workflow transition must be persisted as an ordered event stream capable of read-only deterministic replay and digest verification.
5. **Bounded Failures:** Permanently failing steps must retry with bounded exponential backoff and route to a dead-letter table (`dead_letter_tasks`) with explicit error context.

## Acceptance Criteria
- Interrupted workflows recover automatically after lease expiration.
- Completed steps are never logically re-executed during replay.
- `duplicate_committed_effects == 0` across all acceptance and chaos runs.
- Stale worker commits are rejected and recorded as `STALE_REJECTED`.
- Recovery operates without manual SQL intervention.
