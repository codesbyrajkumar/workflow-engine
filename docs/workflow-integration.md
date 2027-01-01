# Workflow Integration — NovaPay Settlement

## Definition Format (`workflows/novapay_settlement_v1.json`)
Workflows are immutable, versioned JSON documents validated against an allowlist of C++ activity handlers before registration. Attempting to re-register an existing `(name, version)` with a modified payload is rejected.

## Settlement Pipeline
1. `validate_payment`: Validates `transaction_ref`, `account_id`, and positive integer `amount_paise`; records `PAYMENT_VALIDATED` in `side_effects`.
2. `reserve_funds`: Inserts a unique row into `fund_reservations` (`UNIQUE(transaction_ref)`, `UNIQUE(idempotency_key)`) and `side_effects`.
3. `settle_payment`: Inserts a unique row into `payment_settlements` and `side_effects`.
4. `generate_invoice`: Issues a unique `INV-<transaction_ref>` row in `invoices` and marks the workflow `COMPLETED`.

## Monetary Representation
All amounts use 64-bit signed integer paise (`amount_paise > 0`) to avoid floating-point rounding drift. No real external payment rails are called.
