#include "workflow/scheduler/task_queue.hpp"

#include "workflow/events/event_store.hpp"

namespace workflow::scheduler {

TaskQueue::TaskQueue(database::DatabaseConnection& db) : db_(db) {}

void TaskQueue::register_worker(const std::string& worker_id, const std::string& hostname, int pid) {
    pqxx::work tx(db_.raw());
    workflow::database::exec_query(tx, 
        "INSERT INTO workers (worker_id, hostname, pid, status, last_heartbeat_at, started_at) "
        "VALUES ($1, $2, $3, 'ACTIVE', NOW(), NOW()) "
        "ON CONFLICT (worker_id) DO UPDATE "
        "SET hostname = EXCLUDED.hostname, pid = EXCLUDED.pid, "
        "status = 'ACTIVE', last_heartbeat_at = NOW(), started_at = NOW()",
        pqxx::params{worker_id, hostname, pid}
    );
    tx.commit();
}

void TaskQueue::heartbeat_worker(const std::string& worker_id) {
    pqxx::work tx(db_.raw());
    workflow::database::exec_query(tx, 
        "UPDATE workers SET status = 'ACTIVE', last_heartbeat_at = NOW() WHERE worker_id = $1",
        pqxx::params{worker_id}
    );
    tx.commit();
}

void TaskQueue::mark_worker_stopped(const std::string& worker_id) {
    pqxx::work tx(db_.raw());
    workflow::database::exec_query(tx, 
        "UPDATE workers SET status = 'STOPPED', last_heartbeat_at = NOW() WHERE worker_id = $1",
        pqxx::params{worker_id}
    );
    tx.commit();
}

std::optional<ClaimedTask> TaskQueue::claim_next_task(
    const std::string& worker_id,
    int lease_seconds
) {
    pqxx::work tx(db_.raw());

    auto candidate = tx.exec(
        "SELECT t.task_id::text, t.workflow_id::text, w.definition_name, w.definition_version, "
        "t.step_id, t.execution_index, t.activity_type, t.input_json::text, "
        "t.attempt, t.max_attempts, t.initial_backoff_ms, t.max_backoff_ms, t.fencing_token "
        "FROM workflow_tasks t "
        "JOIN workflow_instances w ON w.workflow_id = t.workflow_id "
        "WHERE t.status IN ('PENDING', 'RETRY_SCHEDULED') "
        "AND t.available_at <= NOW() "
        "AND w.status = 'RUNNING' "
        "ORDER BY t.available_at ASC, t.created_at ASC "
        "FOR UPDATE OF t SKIP LOCKED "
        "LIMIT 1"
    );

    if (candidate.empty()) {
        tx.commit();
        return std::nullopt;
    }

    const auto& row = candidate[0];
    ClaimedTask task;
    task.task_id = row[0].as<std::string>();
    task.workflow_id = row[1].as<std::string>();
    task.definition_name = row[2].as<std::string>();
    task.definition_version = row[3].as<int>();
    task.step_id = row[4].as<std::string>();
    task.execution_index = row[5].as<int>();
    task.activity_type = row[6].as<std::string>();
    task.input_json = nlohmann::json::parse(row[7].as<std::string>());
    task.attempt = row[8].as<int>() + 1;
    task.max_attempts = row[9].as<int>();
    task.initial_backoff_ms = row[10].as<int>();
    task.max_backoff_ms = row[11].as<int>();
    task.fencing_token = row[12].as<int64_t>() + 1;

    workflow::database::exec_query(tx, 
        "UPDATE workflow_tasks "
        "SET status = 'LEASED', "
        "attempt = $2, "
        "fencing_token = $3, "
        "lease_owner = $4, "
        "lease_expires_at = NOW() + make_interval(secs => $5), "
        "last_heartbeat_at = NOW(), "
        "updated_at = NOW() "
        "WHERE task_id = $1::uuid",
        pqxx::params{task.task_id, task.attempt, task.fencing_token, worker_id, lease_seconds}
    );

    workflow::database::exec_query(tx, 
        "INSERT INTO activity_attempts "
        "(task_id, workflow_id, step_id, attempt, worker_id, fencing_token, status, started_at) "
        "VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, 'STARTED', NOW())",
        pqxx::params{
            task.task_id,
            task.workflow_id,
            task.step_id,
            task.attempt,
            worker_id,
            task.fencing_token
        }
    );

    events::EventStore store(db_);
    store.append_event_in_tx(
        tx,
        task.workflow_id,
        core::EventType::ACTIVITY_STARTED,
        task.definition_version,
        task.step_id,
        task.attempt,
        {{"worker_id", worker_id}, {"fencing_token", task.fencing_token}, {"task_id", task.task_id}}
    );

    auto prev_rows = workflow::database::exec_query(tx, 
        "SELECT step_id, output_json::text FROM activity_results "
        "WHERE workflow_id = $1::uuid ORDER BY committed_at ASC",
        pqxx::params{task.workflow_id}
    );
    for (const auto& prev : prev_rows) {
        task.previous_outputs[prev[0].as<std::string>()] = nlohmann::json::parse(prev[1].as<std::string>());
    }

    tx.commit();
    return task;
}

bool TaskQueue::renew_task_lease(
    const std::string& task_id,
    const std::string& worker_id,
    int64_t fencing_token,
    int lease_seconds
) {
    pqxx::work tx(db_.raw());
    auto res = workflow::database::exec_query(tx, 
        "UPDATE workflow_tasks "
        "SET status = 'RUNNING', "
        "lease_expires_at = NOW() + make_interval(secs => $4), "
        "last_heartbeat_at = NOW(), "
        "updated_at = NOW() "
        "WHERE task_id = $1::uuid "
        "AND lease_owner = $2 "
        "AND fencing_token = $3 "
        "AND status IN ('LEASED', 'RUNNING') "
        "AND lease_expires_at > NOW() "
        "RETURNING task_id",
        pqxx::params{task_id, worker_id, fencing_token, lease_seconds}
    );
    tx.commit();
    return !res.empty();
}

}
