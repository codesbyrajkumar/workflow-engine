#include "workflow/worker/worker_node.hpp"

#include "workflow/core/failpoint.hpp"
#include "workflow/core/types.hpp"
#include "workflow/core/uuid.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/events/event_store.hpp"
#include "workflow/recovery/recovery_manager.hpp"
#include "workflow/replay/replay_engine.hpp"
#include "workflow/scheduler/retry_policy.hpp"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <thread>
#include <unistd.h>

namespace workflow::worker {

namespace {

std::string local_hostname() {
    char buf[256]{};
    if (::gethostname(buf, sizeof(buf) - 1) == 0) {
        return std::string(buf);
    }
    return "localhost";
}

}

WorkerNode::WorkerNode(WorkerOptions options) : options_(std::move(options)) {}

CommitStatus WorkerNode::commit_activity_success(
    database::DatabaseConnection& db,
    const scheduler::ClaimedTask& task,
    const activities::ActivityContext& ctx,
    const activities::ActivityOutcome& outcome
) {
    core::FailpointManager::trigger("before_commit_tx", task.step_id);

    events::EventStore store(db);
    pqxx::work tx(db.raw());

    auto wf_row = workflow::database::exec_query(tx, 
        "SELECT definition_name, definition_version, status, input_json::text "
        "FROM workflow_instances WHERE workflow_id = $1::uuid FOR UPDATE",
        pqxx::params{task.workflow_id}
    );
    if (wf_row.empty() || wf_row[0][2].as<std::string>() != "RUNNING") {
        tx.commit();
        return CommitStatus::WORKFLOW_NOT_RUNNING;
    }

    auto task_row = workflow::database::exec_query(tx, 
        "SELECT status, lease_owner, fencing_token, (lease_expires_at > NOW()) AS lease_valid "
        "FROM workflow_tasks WHERE task_id = $1::uuid FOR UPDATE",
        pqxx::params{task.task_id}
    );
    if (task_row.empty()) {
        tx.commit();
        return CommitStatus::STALE_FENCING_REJECTED;
    }

    const std::string task_status = task_row[0][0].as<std::string>();
    const bool owner_matches = !task_row[0][1].is_null() &&
                               task_row[0][1].as<std::string>() == options_.worker_id;
    const int64_t db_token = task_row[0][2].as<int64_t>();
    const bool lease_valid = !task_row[0][3].is_null() && task_row[0][3].as<bool>();

    if ((task_status != "LEASED" && task_status != "RUNNING") ||
        !owner_matches ||
        db_token != task.fencing_token ||
        !lease_valid) {
        workflow::database::exec_query(tx, 
            "UPDATE activity_attempts SET status = 'STALE_REJECTED', "
            "error_message = 'Stale fencing token or expired lease', finished_at = NOW() "
            "WHERE task_id = $1::uuid AND attempt = $2 AND status IN ('STARTED', 'LEASE_EXPIRED')",
            pqxx::params{task.task_id, task.attempt}
        );
        tx.commit();
        return CommitStatus::STALE_FENCING_REJECTED;
    }

    auto existing_idem = workflow::database::exec_query(tx, 
        "SELECT 1 FROM idempotency_records WHERE idempotency_key = $1",
        pqxx::params{ctx.idempotency_key}
    );
    if (!existing_idem.empty()) {
        tx.commit();
        return CommitStatus::ALREADY_COMMITTED;
    }

    if (outcome.apply_side_effect) {
        outcome.apply_side_effect(tx, ctx);
    }

    const std::string output_str = outcome.output.dump();

    workflow::database::exec_query(tx, 
        "INSERT INTO activity_results "
        "(task_id, workflow_id, step_id, execution_index, fencing_token, output_json) "
        "VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6::jsonb)",
        pqxx::params{
            task.task_id,
            task.workflow_id,
            task.step_id,
            task.execution_index,
            task.fencing_token,
            output_str
        }
    );

    workflow::database::exec_query(tx, 
        "INSERT INTO idempotency_records "
        "(idempotency_key, workflow_id, task_id, step_id, fencing_token, result_json) "
        "VALUES ($1, $2::uuid, $3::uuid, $4, $5, $6::jsonb)",
        pqxx::params{
            ctx.idempotency_key,
            task.workflow_id,
            task.task_id,
            task.step_id,
            task.fencing_token,
            output_str
        }
    );

    workflow::database::exec_query(tx, 
        "UPDATE workflow_tasks "
        "SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL, updated_at = NOW() "
        "WHERE task_id = $1::uuid",
        pqxx::params{task.task_id}
    );

    workflow::database::exec_query(tx, 
        "UPDATE activity_attempts "
        "SET status = 'COMPLETED', finished_at = NOW() "
        "WHERE task_id = $1::uuid AND attempt = $2",
        pqxx::params{task.task_id, task.attempt}
    );

    store.append_event_in_tx(
        tx,
        task.workflow_id,
        core::EventType::ACTIVITY_COMPLETED,
        task.definition_version,
        task.step_id,
        task.attempt,
        {{"output", outcome.output}, {"fencing_token", task.fencing_token}}
    );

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

    int current_idx = -1;
    for (std::size_t i = 0; i < def.steps.size(); ++i) {
        if (def.steps[i].id == task.step_id) {
            current_idx = static_cast<int>(i);
            break;
        }
    }

    if (current_idx >= 0 && static_cast<std::size_t>(current_idx + 1) < def.steps.size()) {
        const auto& next_step = def.steps[static_cast<std::size_t>(current_idx + 1)];
        const std::string next_task_id = core::generate_uuid_v4();

        workflow::database::exec_query(tx, 
            "INSERT INTO workflow_tasks "
            "(task_id, workflow_id, step_id, execution_index, activity_type, input_json, status, "
            "attempt, max_attempts, initial_backoff_ms, max_backoff_ms, available_at) "
            "VALUES ($1::uuid, $2::uuid, $3, 0, $4, $5::jsonb, 'PENDING', 0, $6, $7, $8, NOW())",
            pqxx::params{
                next_task_id,
                task.workflow_id,
                next_step.id,
                next_step.activity,
                initial_input.dump(),
                next_step.retry_policy.max_attempts,
                next_step.retry_policy.initial_backoff_ms,
                next_step.retry_policy.max_backoff_ms
            }
        );

        store.append_event_in_tx(
            tx,
            task.workflow_id,
            core::EventType::ACTIVITY_SCHEDULED,
            def.version,
            next_step.id,
            std::nullopt,
            {{"activity", next_step.activity}, {"task_id", next_task_id}}
        );

        const auto events = store.read_events_in_tx(tx, task.workflow_id);
        const auto replayed = replay::ReplayEngine::replay_pure(task.workflow_id, def, initial_input, events);
        workflow::database::exec_query(tx, 
            "UPDATE workflow_instances SET state_digest = $2, updated_at = NOW() WHERE workflow_id = $1::uuid",
            pqxx::params{task.workflow_id, replayed.state_digest}
        );
    } else {
        nlohmann::json final_result = outcome.output;
        store.append_event_in_tx(
            tx,
            task.workflow_id,
            core::EventType::WORKFLOW_COMPLETED,
            def.version,
            std::nullopt,
            std::nullopt,
            {{"result", final_result}}
        );

        const auto events = store.read_events_in_tx(tx, task.workflow_id);
        const auto replayed = replay::ReplayEngine::replay_pure(task.workflow_id, def, initial_input, events);
        workflow::database::exec_query(tx, 
            "UPDATE workflow_instances "
            "SET status = 'COMPLETED', result_json = $2::jsonb, state_digest = $3, updated_at = NOW() "
            "WHERE workflow_id = $1::uuid",
            pqxx::params{task.workflow_id, final_result.dump(), replayed.state_digest}
        );
    }

    core::FailpointManager::trigger("after_side_effect_before_commit", task.step_id);
    tx.commit();
    core::FailpointManager::trigger("after_commit", task.step_id);
    return CommitStatus::COMMITTED;
}

void WorkerNode::record_activity_failure(
    database::DatabaseConnection& db,
    const scheduler::ClaimedTask& task,
    const std::string& error_message,
    bool retryable
) {
    events::EventStore store(db);
    pqxx::work tx(db.raw());

    auto wf_row = workflow::database::exec_query(tx, 
        "SELECT definition_name, definition_version, status, input_json::text "
        "FROM workflow_instances WHERE workflow_id = $1::uuid FOR UPDATE",
        pqxx::params{task.workflow_id}
    );
    if (wf_row.empty() || wf_row[0][2].as<std::string>() != "RUNNING") {
        tx.commit();
        return;
    }

    auto task_row = workflow::database::exec_query(tx, 
        "SELECT status, lease_owner, fencing_token "
        "FROM workflow_tasks WHERE task_id = $1::uuid FOR UPDATE",
        pqxx::params{task.task_id}
    );
    if (task_row.empty() ||
        task_row[0][1].is_null() ||
        task_row[0][1].as<std::string>() != options_.worker_id ||
        task_row[0][2].as<int64_t>() != task.fencing_token) {
        tx.commit();
        return;
    }

    workflow::database::exec_query(tx, 
        "UPDATE activity_attempts SET status = 'FAILED', error_message = $3, finished_at = NOW() "
        "WHERE task_id = $1::uuid AND attempt = $2",
        pqxx::params{task.task_id, task.attempt, error_message}
    );

    store.append_event_in_tx(
        tx,
        task.workflow_id,
        core::EventType::ACTIVITY_FAILED,
        task.definition_version,
        task.step_id,
        task.attempt,
        {{"error", error_message}, {"retryable", retryable}}
    );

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

    if (retryable && task.attempt < task.max_attempts) {
        const int backoff_ms = scheduler::calculate_retry_backoff_ms(
            task.initial_backoff_ms,
            task.max_backoff_ms,
            task.attempt
        );
        const double backoff_secs = static_cast<double>(backoff_ms) / 1000.0;

        workflow::database::exec_query(tx, 
            "UPDATE workflow_tasks "
            "SET status = 'RETRY_SCHEDULED', lease_owner = NULL, lease_expires_at = NULL, "
            "last_error = $2, available_at = NOW() + make_interval(secs => $3), updated_at = NOW() "
            "WHERE task_id = $1::uuid",
            pqxx::params{task.task_id, error_message, backoff_secs}
        );

        store.append_event_in_tx(
            tx,
            task.workflow_id,
            core::EventType::RETRY_SCHEDULED,
            def.version,
            task.step_id,
            task.attempt,
            {{"backoff_ms", backoff_ms}, {"next_attempt", task.attempt + 1}}
        );

        const auto events = store.read_events_in_tx(tx, task.workflow_id);
        const auto replayed = replay::ReplayEngine::replay_pure(task.workflow_id, def, initial_input, events);
        workflow::database::exec_query(tx, 
            "UPDATE workflow_instances SET last_error = $2, state_digest = $3, updated_at = NOW() "
            "WHERE workflow_id = $1::uuid",
            pqxx::params{task.workflow_id, error_message, replayed.state_digest}
        );
    } else {
        workflow::database::exec_query(tx, 
            "UPDATE workflow_tasks "
            "SET status = 'DEAD_LETTERED', lease_owner = NULL, lease_expires_at = NULL, "
            "last_error = $2, updated_at = NOW() "
            "WHERE task_id = $1::uuid",
            pqxx::params{task.task_id, error_message}
        );

        workflow::database::exec_query(tx, 
            "INSERT INTO dead_letter_tasks "
            "(task_id, workflow_id, step_id, activity_type, attempts, last_error, payload) "
            "VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7::jsonb) "
            "ON CONFLICT (task_id) DO NOTHING",
            pqxx::params{
                task.task_id,
                task.workflow_id,
                task.step_id,
                task.activity_type,
                task.attempt,
                error_message,
                task.input_json.dump()
            }
        );

        store.append_event_in_tx(
            tx,
            task.workflow_id,
            core::EventType::WORKFLOW_FAILED,
            def.version,
            task.step_id,
            task.attempt,
            {{"error", error_message}, {"dead_lettered", true}}
        );

        const auto events = store.read_events_in_tx(tx, task.workflow_id);
        const auto replayed = replay::ReplayEngine::replay_pure(task.workflow_id, def, initial_input, events);
        workflow::database::exec_query(tx, 
            "UPDATE workflow_instances "
            "SET status = 'FAILED', last_error = $2, state_digest = $3, updated_at = NOW() "
            "WHERE workflow_id = $1::uuid",
            pqxx::params{task.workflow_id, error_message, replayed.state_digest}
        );
    }

    tx.commit();
}

bool WorkerNode::process_one_task() {
    database::DatabaseConnection main_db(options_.db_url);
    scheduler::TaskQueue queue(main_db);
    auto claimed = queue.claim_next_task(options_.worker_id, options_.lease_seconds);
    if (!claimed.has_value()) {
        return false;
    }

    const auto& task = *claimed;
    core::FailpointManager::trigger("after_claim", task.step_id);

    std::atomic<bool> lease_lost{false};
    std::jthread heartbeat_thread([this, task, &lease_lost](std::stop_token stoken) {
        try {
            database::DatabaseConnection hb_db(options_.db_url);
            scheduler::TaskQueue hb_queue(hb_db);
            while (!stoken.stop_requested()) {
                for (int elapsed = 0; elapsed < options_.heartbeat_ms && !stoken.stop_requested(); elapsed += 50) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                }
                if (stoken.stop_requested()) {
                    break;
                }
                hb_queue.heartbeat_worker(options_.worker_id);
                const bool renewed = hb_queue.renew_task_lease(
                    task.task_id,
                    options_.worker_id,
                    task.fencing_token,
                    options_.lease_seconds
                );
                if (!renewed) {
                    lease_lost.store(true);
                    break;
                }
            }
        } catch (...) {
            lease_lost.store(true);
        }
    });

    activities::ActivityContext ctx;
    ctx.workflow_id = task.workflow_id;
    ctx.task_id = task.task_id;
    ctx.step_id = task.step_id;
    ctx.execution_index = task.execution_index;
    ctx.attempt = task.attempt;
    ctx.fencing_token = task.fencing_token;
    ctx.idempotency_key = core::make_idempotency_key(task.workflow_id, task.step_id, task.execution_index);
    ctx.input = task.input_json;
    ctx.previous_outputs = task.previous_outputs;

    try {
        core::FailpointManager::trigger("during_activity", task.step_id);
        auto outcome = registry_.execute(task.activity_type, ctx);
        heartbeat_thread.request_stop();
        if (heartbeat_thread.joinable()) {
            heartbeat_thread.join();
        }
        commit_activity_success(main_db, task, ctx, outcome);
    } catch (const activities::NonRetryableActivityError& ex) {
        heartbeat_thread.request_stop();
        if (heartbeat_thread.joinable()) {
            heartbeat_thread.join();
        }
        record_activity_failure(main_db, task, ex.what(), false);
    } catch (const std::exception& ex) {
        heartbeat_thread.request_stop();
        if (heartbeat_thread.joinable()) {
            heartbeat_thread.join();
        }
        record_activity_failure(main_db, task, ex.what(), true);
    }

    return true;
}

void WorkerNode::run(std::atomic<bool>& stop_flag) {
    database::DatabaseConnection reg_db(options_.db_url);
    scheduler::TaskQueue reg_queue(reg_db);
    reg_queue.register_worker(options_.worker_id, local_hostname(), static_cast<int>(::getpid()));

    std::jthread recovery_thread;
    if (options_.enable_recovery) {
        recovery_thread = std::jthread([this, &stop_flag](std::stop_token stoken) {
            try {
                database::DatabaseConnection rec_db(options_.db_url);
                recovery::RecoveryManager manager(rec_db);
                while (!stoken.stop_requested() && !stop_flag.load()) {
                    manager.sweep_expired_leases();
                    for (int elapsed = 0; elapsed < options_.recovery_ms && !stoken.stop_requested() && !stop_flag.load(); elapsed += 50) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    }
                }
            } catch (...) {
            }
        });
    }

    int processed = 0;
    auto last_hb = std::chrono::steady_clock::now();

    while (!stop_flag.load()) {
        const bool did_work = process_one_task();
        if (did_work) {
            ++processed;
            if (options_.max_tasks > 0 && processed >= options_.max_tasks) {
                break;
            }
        } else {
            const auto now = std::chrono::steady_clock::now();
            if (std::chrono::duration_cast<std::chrono::milliseconds>(now - last_hb).count() >= options_.heartbeat_ms) {
                reg_queue.heartbeat_worker(options_.worker_id);
                last_hb = now;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(options_.poll_ms));
        }
    }

    if (recovery_thread.joinable()) {
        recovery_thread.request_stop();
        recovery_thread.join();
    }

    reg_queue.mark_worker_stopped(options_.worker_id);
}

}
