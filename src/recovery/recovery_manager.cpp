#include "workflow/recovery/recovery_manager.hpp"

#include "workflow/core/types.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/events/event_store.hpp"
#include "workflow/replay/replay_engine.hpp"
#include "workflow/scheduler/retry_policy.hpp"

#include <string>

namespace workflow::recovery {

RecoveryManager::RecoveryManager(database::DatabaseConnection& db) : db_(db) {}

RecoveryStats RecoveryManager::sweep_expired_leases(int batch_limit) {
    RecoveryStats stats;
    events::EventStore store(db_);

    for (int i = 0; i < batch_limit; ++i) {
        pqxx::work tx(db_.raw());

        auto expired = tx.exec(
            "SELECT t.task_id::text, t.workflow_id::text, t.step_id, t.activity_type, "
            "t.input_json::text, t.attempt, t.max_attempts, t.initial_backoff_ms, "
            "t.max_backoff_ms, t.lease_owner, t.fencing_token "
            "FROM workflow_tasks t "
            "WHERE t.status IN ('LEASED', 'RUNNING') "
            "AND t.lease_expires_at IS NOT NULL "
            "AND t.lease_expires_at <= NOW() "
            "ORDER BY t.lease_expires_at ASC "
            "FOR UPDATE OF t SKIP LOCKED "
            "LIMIT 1"
        );

        if (expired.empty()) {
            tx.commit();
            break;
        }

        ++stats.scanned;
        const auto& row = expired[0];
        const std::string task_id = row[0].as<std::string>();
        const std::string workflow_id = row[1].as<std::string>();
        const std::string step_id = row[2].as<std::string>();
        const std::string activity_type = row[3].as<std::string>();
        const std::string input_str = row[4].as<std::string>();
        const int attempt = row[5].as<int>();
        const int max_attempts = row[6].as<int>();
        const int initial_backoff_ms = row[7].as<int>();
        const int max_backoff_ms = row[8].as<int>();
        const std::string stale_owner = row[9].is_null() ? "" : row[9].as<std::string>();
        const int64_t stale_token = row[10].as<int64_t>();

        auto wf_row = workflow::database::exec_query(tx, 
            "SELECT definition_name, definition_version, status, input_json::text "
            "FROM workflow_instances WHERE workflow_id = $1::uuid FOR UPDATE",
            pqxx::params{workflow_id}
        );

        if (wf_row.empty() || wf_row[0][2].as<std::string>() != "RUNNING") {
            workflow::database::exec_query(tx, 
                "UPDATE workflow_tasks "
                "SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL, updated_at = NOW() "
                "WHERE task_id = $1::uuid",
                pqxx::params{task_id}
            );
            tx.commit();
            continue;
        }

        const std::string def_name = wf_row[0][0].as<std::string>();
        const int def_version = wf_row[0][1].as<int>();
        const nlohmann::json initial_input = nlohmann::json::parse(wf_row[0][3].as<std::string>());

        auto def_row = workflow::database::exec_query(tx, 
            "SELECT definition_json::text FROM workflow_definitions WHERE name = $1 AND version = $2",
            pqxx::params{def_name, def_version}
        );
        const auto def = engine::parse_and_validate_definition(
            nlohmann::json::parse(def_row[0][0].as<std::string>())
        );

        workflow::database::exec_query(tx, 
            "UPDATE activity_attempts "
            "SET status = 'LEASE_EXPIRED', error_message = 'Worker lease expired', finished_at = NOW() "
            "WHERE task_id = $1::uuid AND attempt = $2 AND status = 'STARTED'",
            pqxx::params{task_id, attempt}
        );

        store.append_event_in_tx(
            tx,
            workflow_id,
            core::EventType::LEASE_EXPIRED,
            def_version,
            step_id,
            attempt,
            {
                {"task_id", task_id},
                {"stale_owner", stale_owner},
                {"stale_fencing_token", stale_token}
            }
        );

        if (attempt < max_attempts) {
            const int backoff_ms = scheduler::calculate_retry_backoff_ms(
                initial_backoff_ms,
                max_backoff_ms,
                attempt
            );
            const double backoff_secs = static_cast<double>(backoff_ms) / 1000.0;

            workflow::database::exec_query(tx, 
                "UPDATE workflow_tasks "
                "SET status = 'RETRY_SCHEDULED', "
                "lease_owner = NULL, "
                "lease_expires_at = NULL, "
                "last_error = 'Worker lease expired; recovered for retry', "
                "available_at = NOW() + make_interval(secs => $2), "
                "updated_at = NOW() "
                "WHERE task_id = $1::uuid",
                pqxx::params{task_id, backoff_secs}
            );

            store.append_event_in_tx(
                tx,
                workflow_id,
                core::EventType::RETRY_SCHEDULED,
                def_version,
                step_id,
                attempt,
                {{"reason", "LEASE_EXPIRED"}, {"backoff_ms", backoff_ms}, {"next_attempt", attempt + 1}}
            );

            const auto events = store.read_events_in_tx(tx, workflow_id);
            const auto replayed = replay::ReplayEngine::replay_pure(workflow_id, def, initial_input, events);
            workflow::database::exec_query(tx, 
                "UPDATE workflow_instances SET state_digest = $2, updated_at = NOW() "
                "WHERE workflow_id = $1::uuid",
                pqxx::params{workflow_id, replayed.state_digest}
            );

            ++stats.requeued;
        } else {
            const std::string err = "Attempts exhausted after worker lease expiration";

            workflow::database::exec_query(tx, 
                "UPDATE workflow_tasks "
                "SET status = 'DEAD_LETTERED', "
                "lease_owner = NULL, "
                "lease_expires_at = NULL, "
                "last_error = $2, "
                "updated_at = NOW() "
                "WHERE task_id = $1::uuid",
                pqxx::params{task_id, err}
            );

            workflow::database::exec_query(tx, 
                "INSERT INTO dead_letter_tasks "
                "(task_id, workflow_id, step_id, activity_type, attempts, last_error, payload) "
                "VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7::jsonb) "
                "ON CONFLICT (task_id) DO NOTHING",
                pqxx::params{task_id, workflow_id, step_id, activity_type, attempt, err, input_str}
            );

            store.append_event_in_tx(
                tx,
                workflow_id,
                core::EventType::WORKFLOW_FAILED,
                def_version,
                step_id,
                attempt,
                {{"error", err}, {"dead_lettered", true}}
            );

            const auto events = store.read_events_in_tx(tx, workflow_id);
            const auto replayed = replay::ReplayEngine::replay_pure(workflow_id, def, initial_input, events);
            workflow::database::exec_query(tx, 
                "UPDATE workflow_instances "
                "SET status = 'FAILED', last_error = $2, state_digest = $3, updated_at = NOW() "
                "WHERE workflow_id = $1::uuid",
                pqxx::params{workflow_id, err, replayed.state_digest}
            );

            ++stats.dead_lettered;
        }

        tx.commit();
    }

    return stats;
}

}
