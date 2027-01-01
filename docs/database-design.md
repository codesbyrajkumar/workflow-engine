# PostgreSQL Database Design

Migrations are versioned in `migrations/001_init.sql` and tracked via `schema_migrations`.

## Core Tables
- `workflow_definitions`: Immutable `(name, version)` primary key + `definition_hash`.
- `workflow_instances`: Durable workflow projection (`status`, `last_event_seq`, `state_digest`, `input_json`, `result_json`).
- `workflow_events`: Append-only history with `UNIQUE(workflow_id, seq_no)`.
- `workflow_tasks`: Durable queue with `UNIQUE(workflow_id, step_id, execution_index)`, monotonic `fencing_token`, `lease_owner`, `lease_expires_at`, and partial indexes on claimable and expired rows.
- `activity_attempts`: Per-attempt execution audit (`STARTED`, `COMPLETED`, `FAILED`, `LEASE_EXPIRED`, `STALE_REJECTED`).
- `activity_results` & `idempotency_records`: Durable step outputs and logical deduplication keys.
- `side_effects`, `fund_reservations`, `payment_settlements`, `invoices`: Simulated financial ledger with `UNIQUE(transaction_ref)` and `UNIQUE(idempotency_key)`.
- `dead_letter_tasks` & `workers`: Terminal failure queue and worker liveness registry.

## Query Security
All SQL statements use `libpqxx` parameterized execution (`pqxx::params`), a dedicated non-superuser `workflow_app` role, environment-variable credentials, and localhost-only PostgreSQL binding.
