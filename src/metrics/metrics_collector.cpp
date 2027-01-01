#include "workflow/metrics/metrics_collector.hpp"

namespace workflow::metrics {

MetricsCollector::MetricsCollector(database::DatabaseConnection& db) : db_(db) {}

nlohmann::json MetricsCollector::collect() {
    pqxx::read_transaction tx(db_.raw());

    auto wf_stats = tx.exec(
        "SELECT "
        "COUNT(*) AS total, "
        "COUNT(*) FILTER (WHERE status = 'RUNNING') AS running, "
        "COUNT(*) FILTER (WHERE status = 'COMPLETED') AS completed, "
        "COUNT(*) FILTER (WHERE status = 'FAILED') AS failed, "
        "COUNT(*) FILTER (WHERE status = 'CANCELLED') AS cancelled "
        "FROM workflow_instances"
    );

    auto task_stats = tx.exec(
        "SELECT "
        "COUNT(*) FILTER (WHERE status IN ('PENDING', 'RETRY_SCHEDULED')) AS pending, "
        "COUNT(*) FILTER (WHERE status IN ('LEASED', 'RUNNING')) AS in_flight, "
        "COUNT(*) FILTER (WHERE status IN ('LEASED', 'RUNNING') AND lease_expires_at <= NOW()) AS expired_leases, "
        "COUNT(*) FILTER (WHERE attempt > 1) AS retried_tasks, "
        "COUNT(*) FILTER (WHERE status = 'DEAD_LETTERED') AS dead_letter_tasks "
        "FROM workflow_tasks"
    );

    auto worker_stats = tx.exec(
        "SELECT "
        "COUNT(*) AS total_workers, "
        "COUNT(*) FILTER (WHERE status = 'ACTIVE' AND last_heartbeat_at >= NOW() - INTERVAL '30 seconds') AS active_workers "
        "FROM workers"
    );

    auto event_stats = tx.exec(
        "SELECT "
        "COUNT(*) FILTER (WHERE event_type = 'LEASE_EXPIRED') AS recovery_events, "
        "COUNT(*) FILTER (WHERE event_type = 'RETRY_SCHEDULED') AS retry_events "
        "FROM workflow_events"
    );

    auto attempt_stats = tx.exec(
        "SELECT "
        "COUNT(*) FILTER (WHERE status = 'STALE_REJECTED') AS stale_rejections "
        "FROM activity_attempts"
    );

    auto dup_stats = tx.exec(
        "SELECT "
        "(SELECT COUNT(*) FROM (SELECT idempotency_key FROM side_effects GROUP BY idempotency_key HAVING COUNT(*) > 1) s) + "
        "(SELECT COUNT(*) FROM (SELECT transaction_ref FROM fund_reservations GROUP BY transaction_ref HAVING COUNT(*) > 1) r) + "
        "(SELECT COUNT(*) FROM (SELECT transaction_ref FROM payment_settlements GROUP BY transaction_ref HAVING COUNT(*) > 1) p) + "
        "(SELECT COUNT(*) FROM (SELECT transaction_ref FROM invoices GROUP BY transaction_ref HAVING COUNT(*) > 1) i) "
        "AS duplicate_effects"
    );

    auto latency_stats = tx.exec(
        "SELECT "
        "COALESCE(ROUND(EXTRACT(EPOCH FROM AVG(updated_at - created_at)) * 1000.0, 2), 0) AS avg_ms "
        "FROM workflow_instances WHERE status = 'COMPLETED'"
    );

    return {
        {"workflows", {
            {"total", wf_stats[0][0].as<int64_t>()},
            {"running", wf_stats[0][1].as<int64_t>()},
            {"completed", wf_stats[0][2].as<int64_t>()},
            {"failed", wf_stats[0][3].as<int64_t>()},
            {"cancelled", wf_stats[0][4].as<int64_t>()}
        }},
        {"tasks", {
            {"pending", task_stats[0][0].as<int64_t>()},
            {"in_flight", task_stats[0][1].as<int64_t>()},
            {"expired_leases", task_stats[0][2].as<int64_t>()},
            {"retried", task_stats[0][3].as<int64_t>()},
            {"dead_lettered", task_stats[0][4].as<int64_t>()}
        }},
        {"workers", {
            {"total", worker_stats[0][0].as<int64_t>()},
            {"active", worker_stats[0][1].as<int64_t>()}
        }},
        {"reliability", {
            {"recovery_events", event_stats[0][0].as<int64_t>()},
            {"retry_events", event_stats[0][1].as<int64_t>()},
            {"stale_commit_rejections", attempt_stats[0][0].as<int64_t>()},
            {"duplicate_committed_effects", dup_stats[0][0].as<int64_t>()},
            {"avg_completed_latency_ms", latency_stats[0][0].as<double>()}
        }}
    };
}

}
