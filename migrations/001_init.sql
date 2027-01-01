CREATE TABLE IF NOT EXISTS workflow_definitions (
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    definition_json JSONB NOT NULL,
    definition_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (name, version)
);

CREATE TABLE IF NOT EXISTS workflow_instances (
    workflow_id UUID PRIMARY KEY,
    definition_name TEXT NOT NULL,
    definition_version INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'CREATED',
        'RUNNING',
        'WAITING',
        'WAITING_APPROVAL',
        'COMPLETED',
        'FAILED',
        'CANCELLED'
    )),
    input_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    result_json JSONB,
    last_error TEXT,
    last_event_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_event_seq >= 0),
    state_digest TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (definition_name, definition_version)
        REFERENCES workflow_definitions (name, version)
        ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS workflow_events (
    event_id BIGSERIAL PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    seq_no BIGINT NOT NULL CHECK (seq_no > 0),
    event_type TEXT NOT NULL CHECK (event_type IN (
        'WORKFLOW_STARTED',
        'ACTIVITY_SCHEDULED',
        'ACTIVITY_STARTED',
        'ACTIVITY_COMPLETED',
        'ACTIVITY_FAILED',
        'RETRY_SCHEDULED',
        'LEASE_EXPIRED',
        'TIMER_SCHEDULED',
        'TIMER_FIRED',
        'APPROVAL_REQUESTED',
        'APPROVAL_GRANTED',
        'APPROVAL_REJECTED',
        'WORKFLOW_COMPLETED',
        'WORKFLOW_FAILED',
        'WORKFLOW_CANCELLED'
    )),
    definition_version INTEGER NOT NULL CHECK (definition_version > 0),
    step_id TEXT,
    attempt INTEGER CHECK (attempt IS NULL OR attempt > 0),
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workflow_id, seq_no)
);

CREATE TABLE IF NOT EXISTS workers (
    worker_id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    pid INTEGER NOT NULL CHECK (pid > 0),
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'STOPPED', 'STALE')),
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS workflow_tasks (
    task_id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    step_id TEXT NOT NULL,
    execution_index INTEGER NOT NULL DEFAULT 0 CHECK (execution_index >= 0),
    activity_type TEXT NOT NULL,
    input_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL CHECK (status IN (
        'PENDING',
        'LEASED',
        'RUNNING',
        'RETRY_SCHEDULED',
        'COMPLETED',
        'FAILED',
        'DEAD_LETTERED',
        'CANCELLED'
    )),
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    initial_backoff_ms INTEGER NOT NULL DEFAULT 500 CHECK (initial_backoff_ms >= 0),
    max_backoff_ms INTEGER NOT NULL DEFAULT 10000 CHECK (max_backoff_ms >= initial_backoff_ms),
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    last_heartbeat_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workflow_id, step_id, execution_index)
);

CREATE TABLE IF NOT EXISTS activity_attempts (
    attempt_id BIGSERIAL PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES workflow_tasks (task_id) ON DELETE RESTRICT,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    step_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    worker_id TEXT NOT NULL,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    status TEXT NOT NULL CHECK (status IN (
        'STARTED',
        'COMPLETED',
        'FAILED',
        'LEASE_EXPIRED',
        'STALE_REJECTED'
    )),
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    UNIQUE (task_id, attempt)
);

CREATE TABLE IF NOT EXISTS activity_results (
    task_id UUID PRIMARY KEY REFERENCES workflow_tasks (task_id) ON DELETE RESTRICT,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    step_id TEXT NOT NULL,
    execution_index INTEGER NOT NULL DEFAULT 0 CHECK (execution_index >= 0),
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    output_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workflow_id, step_id, execution_index)
);

CREATE TABLE IF NOT EXISTS idempotency_records (
    idempotency_key TEXT PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    task_id UUID NOT NULL REFERENCES workflow_tasks (task_id) ON DELETE RESTRICT,
    step_id TEXT NOT NULL,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    result_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS side_effects (
    effect_id BIGSERIAL PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    task_id UUID NOT NULL REFERENCES workflow_tasks (task_id) ON DELETE RESTRICT,
    effect_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fund_reservations (
    reservation_id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    transaction_ref TEXT NOT NULL UNIQUE,
    account_id TEXT NOT NULL,
    amount_paise BIGINT NOT NULL CHECK (amount_paise > 0),
    idempotency_key TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payment_settlements (
    settlement_id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    transaction_ref TEXT NOT NULL UNIQUE,
    account_id TEXT NOT NULL,
    amount_paise BIGINT NOT NULL CHECK (amount_paise > 0),
    idempotency_key TEXT NOT NULL UNIQUE,
    settled_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS invoices (
    invoice_id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    transaction_ref TEXT NOT NULL UNIQUE,
    invoice_number TEXT NOT NULL UNIQUE,
    amount_paise BIGINT NOT NULL CHECK (amount_paise > 0),
    idempotency_key TEXT NOT NULL UNIQUE,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dead_letter_tasks (
    dlq_id BIGSERIAL PRIMARY KEY,
    task_id UUID NOT NULL UNIQUE REFERENCES workflow_tasks (task_id) ON DELETE RESTRICT,
    workflow_id UUID NOT NULL REFERENCES workflow_instances (workflow_id) ON DELETE RESTRICT,
    step_id TEXT NOT NULL,
    activity_type TEXT NOT NULL,
    attempts INTEGER NOT NULL CHECK (attempts > 0),
    last_error TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    dead_lettered_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_workflow_instances_status
    ON workflow_instances (status, created_at);

CREATE INDEX IF NOT EXISTS idx_workflow_events_wf_seq
    ON workflow_events (workflow_id, seq_no);

CREATE INDEX IF NOT EXISTS idx_workflow_tasks_claimable
    ON workflow_tasks (available_at, created_at)
    WHERE status IN ('PENDING', 'RETRY_SCHEDULED');

CREATE INDEX IF NOT EXISTS idx_workflow_tasks_expired
    ON workflow_tasks (lease_expires_at)
    WHERE status IN ('LEASED', 'RUNNING');

CREATE INDEX IF NOT EXISTS idx_workflow_tasks_workflow
    ON workflow_tasks (workflow_id, created_at);

CREATE INDEX IF NOT EXISTS idx_activity_attempts_task
    ON activity_attempts (task_id, attempt);

CREATE INDEX IF NOT EXISTS idx_idempotency_workflow
    ON idempotency_records (workflow_id);

CREATE INDEX IF NOT EXISTS idx_side_effects_workflow
    ON side_effects (workflow_id);