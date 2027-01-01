#include "workflow/activities/activity_registry.hpp"
#include "workflow/core/config.hpp"
#include "workflow/core/types.hpp"
#include "workflow/core/uuid.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/database/migrator.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/orchestrator.hpp"
#include "workflow/recovery/recovery_manager.hpp"
#include "workflow/replay/replay_engine.hpp"
#include "workflow/scheduler/retry_policy.hpp"
#include "workflow/scheduler/task_queue.hpp"
#include "workflow/worker/worker_node.hpp"

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("Phase 4 assertion failed: " + message);
    }
}

void expire_task_lease_now(workflow::database::DatabaseConnection& db, const std::string& task_id) {
    pqxx::work tx(db.raw());
    workflow::database::exec_query(tx, 
        "UPDATE workflow_tasks "
        "SET lease_expires_at = NOW() - INTERVAL '5 seconds' "
        "WHERE task_id = $1::uuid",
        pqxx::params{task_id}
    );
    tx.commit();
}

void make_task_available_now(workflow::database::DatabaseConnection& db, const std::string& task_id) {
    pqxx::work tx(db.raw());
    workflow::database::exec_query(tx, 
        "UPDATE workflow_tasks "
        "SET available_at = NOW() - INTERVAL '1 second' "
        "WHERE task_id = $1::uuid",
        pqxx::params{task_id}
    );
    tx.commit();
}

}

int main() {
    try {
        require(workflow::scheduler::calculate_retry_backoff_ms(250, 2000, 1) == 250, "Attempt 1 backoff");
        require(workflow::scheduler::calculate_retry_backoff_ms(250, 2000, 2) == 500, "Attempt 2 backoff");
        require(workflow::scheduler::calculate_retry_backoff_ms(250, 2000, 3) == 1000, "Attempt 3 backoff");
        require(workflow::scheduler::calculate_retry_backoff_ms(250, 2000, 5) == 2000, "Capped backoff");

        const auto cfg = workflow::core::load_config("WORKFLOW_TEST_DB_URL");
        workflow::database::DatabaseConnection db(cfg.db_url);
        workflow::database::Migrator migrator(db);
        migrator.apply_directory(WORKFLOW_MIGRATIONS_DIR);

        workflow::engine::DefinitionRegistry def_reg(db);
        const auto sample_def = workflow::engine::load_definition_file(WORKFLOW_SAMPLE_DEF);
        def_reg.register_definition(sample_def.raw_json);

        workflow::engine::WorkflowOrchestrator orchestrator(db);
        workflow::scheduler::TaskQueue queue(db);
        workflow::recovery::RecoveryManager recovery(db);
        workflow::activities::ActivityRegistry act_reg;

        {
            const std::string tx_ref = "FENCE-" + workflow::core::generate_uuid_v4().substr(0, 10);
            const nlohmann::json input = {
                {"transaction_ref", tx_ref},
                {"account_id", "ACC-FENCE-1"},
                {"amount_paise", 750000}
            };
            const std::string wf_id = orchestrator.start_workflow("payment_settlement", 1, input);

            auto claim_a = queue.claim_next_task("worker-A", 10);
            require(claim_a.has_value(), "Worker A must claim task");
            require(claim_a->workflow_id == wf_id, "Claimed task must match workflow");
            require(claim_a->fencing_token == 1, "Initial fencing token must be 1");

            expire_task_lease_now(db, claim_a->task_id);

            const auto rec_stats = recovery.sweep_expired_leases();
            require(rec_stats.requeued >= 1, "Recovery manager must requeue expired task");
            make_task_available_now(db, claim_a->task_id);

            auto claim_b = queue.claim_next_task("worker-B", 10);
            require(claim_b.has_value(), "Worker B must claim recovered task");
            require(claim_b->task_id == claim_a->task_id, "Logical task identity must be preserved");
            require(claim_b->attempt == 2, "Attempt count must increment to 2");
            require(claim_b->fencing_token == 2, "Fencing token must increment to 2");

            workflow::activities::ActivityContext ctx_a;
            ctx_a.workflow_id = claim_a->workflow_id;
            ctx_a.task_id = claim_a->task_id;
            ctx_a.step_id = claim_a->step_id;
            ctx_a.execution_index = claim_a->execution_index;
            ctx_a.attempt = claim_a->attempt;
            ctx_a.fencing_token = claim_a->fencing_token;
            ctx_a.idempotency_key = workflow::core::make_idempotency_key(wf_id, claim_a->step_id, 0);
            ctx_a.input = claim_a->input_json;
            const auto out_a = act_reg.execute(claim_a->activity_type, ctx_a);

            workflow::worker::WorkerOptions opts_a;
            opts_a.worker_id = "worker-A";
            opts_a.db_url = cfg.db_url;
            workflow::worker::WorkerNode node_a(opts_a);
            const auto status_a = node_a.commit_activity_success(db, *claim_a, ctx_a, out_a);
            require(
                status_a == workflow::worker::CommitStatus::STALE_FENCING_REJECTED,
                "Stale Worker A commit must be rejected"
            );

            workflow::activities::ActivityContext ctx_b = ctx_a;
            ctx_b.attempt = claim_b->attempt;
            ctx_b.fencing_token = claim_b->fencing_token;
            const auto out_b = act_reg.execute(claim_b->activity_type, ctx_b);

            workflow::worker::WorkerOptions opts_b;
            opts_b.worker_id = "worker-B";
            opts_b.db_url = cfg.db_url;
            workflow::worker::WorkerNode node_b(opts_b);
            const auto status_b = node_b.commit_activity_success(db, *claim_b, ctx_b, out_b);
            require(
                status_b == workflow::worker::CommitStatus::COMMITTED,
                "Fresh Worker B commit must succeed"
            );

            while (node_b.process_one_task()) {
            }

            const auto summary = orchestrator.get_workflow(wf_id);
            require(summary.status == workflow::core::WorkflowStatus::COMPLETED, "Recovered workflow must complete");

            const auto replay = workflow::replay::ReplayEngine::replay_from_db(db, wf_id);
            require(replay.matches_persisted_projection, "Replay must match after lease recovery");

            {
                pqxx::read_transaction verify_tx(db.raw());
                const auto effects_count = workflow::database::exec_query(verify_tx, 
                    "SELECT COUNT(*) FROM side_effects WHERE workflow_id = $1::uuid",
                    pqxx::params{wf_id}
                )[0][0].as<int64_t>();
                const auto stale_count = workflow::database::exec_query(verify_tx, 
                    "SELECT COUNT(*) FROM activity_attempts WHERE workflow_id = $1::uuid AND status = 'STALE_REJECTED'",
                    pqxx::params{wf_id}
                )[0][0].as<int64_t>();
                require(effects_count == 4, "Exactly 4 side_effects rows expected");
                require(stale_count == 1, "Exactly 1 STALE_REJECTED attempt expected");
            }
        }

        {
            const nlohmann::json fail_def = {
                {"name", "retry_exhaustion_test"},
                {"version", 1},
                {"steps", {
                    {
                        {"id", "fail_step"},
                        {"activity", "always_fail_activity"},
                        {"max_attempts", 2},
                        {"initial_backoff_ms", 10},
                        {"max_backoff_ms", 50}
                    }
                }}
            };
            def_reg.register_definition(fail_def);

            const std::string wf_id = orchestrator.start_workflow("retry_exhaustion_test", 1, {{"case", "dlq"}});
            workflow::worker::WorkerOptions opts;
            opts.worker_id = "worker-dlq";
            opts.db_url = cfg.db_url;
            workflow::worker::WorkerNode node(opts);

            require(node.process_one_task(), "Attempt 1 should execute and schedule retry");
            std::this_thread::sleep_for(std::chrono::milliseconds(40));
            require(node.process_one_task(), "Attempt 2 should exhaust retries and dead-letter");

            const auto summary = orchestrator.get_workflow(wf_id);
            require(summary.status == workflow::core::WorkflowStatus::FAILED, "Exhausted workflow must be FAILED");

            {
                pqxx::read_transaction verify_tx(db.raw());
                const auto dlq_count = workflow::database::exec_query(verify_tx, 
                    "SELECT COUNT(*) FROM dead_letter_tasks WHERE workflow_id = $1::uuid",
                    pqxx::params{wf_id}
                )[0][0].as<int64_t>();
                require(dlq_count == 1, "Task must be recorded in dead_letter_tasks");
            }

            const auto replay = workflow::replay::ReplayEngine::replay_from_db(db, wf_id);
            require(replay.matches_persisted_projection, "Replay must match FAILED workflow");
        }

        {
            const std::string tx_ref = "CANCEL-" + workflow::core::generate_uuid_v4().substr(0, 10);
            const std::string wf_id = orchestrator.start_workflow(
                "payment_settlement",
                1,
                {{"transaction_ref", tx_ref}, {"account_id", "ACC-CAN-1"}, {"amount_paise", 10000}}
            );
            require(orchestrator.cancel_workflow(wf_id, "Operator requested stop"), "Cancellation must succeed");
            const auto summary = orchestrator.get_workflow(wf_id);
            require(summary.status == workflow::core::WorkflowStatus::CANCELLED, "Workflow must be CANCELLED");

            const auto replay = workflow::replay::ReplayEngine::replay_from_db(db, wf_id);
            require(replay.matches_persisted_projection, "Replay must match CANCELLED workflow");
        }

        std::cout << "phase4_recovery passed (fencing, lease recovery, DLQ, cancellation verified)\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "phase4_recovery failed: " << ex.what() << "\n";
        return 1;
    }
}
