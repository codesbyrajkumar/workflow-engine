# Deployment & Operations Runbook

## Prerequisites
- PostgreSQL running on `127.0.0.1:5432` with restricted role `workflow_app`.
- `.env` populated from `.env.example` (never commit `.env`).

## Startup Sequence
1. Load environment: `set -a && source .env && set +a`
2. Apply migrations: `./build/release/workflow-cli migrate`
3. Register workflow definition: `./build/release/workflow-cli register --file workflows/novapay_settlement_v1.json`
4. Start API server + recovery sweeper: `./build/release/workflow-server --host 127.0.0.1 --port 8080`
5. Start 2+ independent worker processes:
   - `./build/release/workflow-worker --id worker-1`
   - `./build/release/workflow-worker --id worker-2`

## Operational Checks
- Readiness probe: `curl -sf http://127.0.0.1:8080/ready`
- Live metrics & duplicate check: `./build/release/workflow-cli metrics`
- SQL invariant audit: `psql "$WORKFLOW_DB_URL" -f scripts/verify_invariants.sql`
- Manual lease sweep (if server is offline): `./build/release/workflow-cli recover`
