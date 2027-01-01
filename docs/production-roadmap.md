# Production Limitations & Future Roadmap

## Explicitly Excluded from v0.1.0
- Distributed consensus (Raft/Paxos) and multi-region active-active deployment.
- PostgreSQL streaming replication, automatic failover, and connection pooling (PgBouncer).
- Enterprise authentication/authorization (OIDC/mTLS) and tenant isolation (PostgreSQL RLS).
- Arbitrary external exactly-once execution or untrusted user-supplied code execution.
- Kubernetes operators and Prometheus/OpenTelemetry exporters.

## Planned Extensions
1. **v0.2.0:** Transactional outbox dispatcher, durable PostgreSQL timers, and human-in-the-loop approval endpoints.
2. **v0.3.0:** Conditional branching and DAG execution with bounded C++ thread pool concurrency per worker.
3. **v0.4.0:** Connection pooling, Prometheus `/metrics` exposition, and mTLS/JWT API authentication.
