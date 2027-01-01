#include "workflow/core/config.hpp"
#include "workflow/core/uuid.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/database/migrator.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/orchestrator.hpp"
#include "workflow/replay/replay_engine.hpp"
#include "workflow/scheduler/task_queue.hpp"
#include "workflow/worker/worker_node.hpp"

#include <atomic>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("Phase 3 assertion failed: " + message);
    }
}

}

int main() {
    try {
        const auto cfg = workflow::core::load_config("WORKFLOW_TEST_DB_URL");
        workflow::database::DatabaseConnection db(cfg.db_url);
        workflow::database::Migrator migrator(db);
        migrator.apply_directory(WORKFLOW_MIGRATIONS_DIR);

        workflow::engine::DefinitionRegistry registry(db);
        const auto def = workflow::engine::load_definition_file(WORKFLOW_SAMPLE_DEF);
        registry.register_definition(def.raw_json);

        workflow::engine::WorkflowOrchestrator orchestrator(db);
        const std::string tx_ref = "NP-" + workflow::core::generate_uuid_v4().substr(0, 12);
        const nlohmann::json input = {
            {"transaction_ref", tx_ref},
            {"account_id", "ACC-NOVAPAY-001"},
            {"amount_paise", 1250000},
            {"simulated_delay_ms", 25}
        };

        const std::string wf_id = orchestrator.start_workflow("payment_settlement", 1, input);

        workflow::worker::WorkerOptions opts1;
        opts1.worker_id = "test-worker-1";
        opts1.db_url = cfg.db_url;
        opts1.lease_seconds = 10;
        opts1.heartbeat_ms = 200;
        opts1.poll_ms = 50;

        workflow::worker::WorkerOptions opts2 = opts1;
        opts2.worker_id = "test-worker-2";

        std::atomic<bool> stop{false};
        std::jthread t1([&] {
            workflow::worker::WorkerNode w1(opts1);
            w1.run(stop);
        });
        std::jthread t2([&] {
            workflow::worker::WorkerNode w2(opts2);
            w2.run(stop);
        });

        bool completed = false;
        for (int i = 0; i < 100; ++i) {
            const auto summary = orchestrator.get_workflow(wf_id);
            if (summary.status == workflow::core::WorkflowStatus::COMPLETED) {
                completed = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }

        stop.store(true);
        t1.join();
        t2.join();

        require(completed, "NovaPay settlement workflow must reach COMPLETED");

        const auto replay = workflow::replay::ReplayEngine::replay_from_db(db, wf_id);
        require(replay.matches_persisted_projection, "Replay must match persisted projection: " + replay.divergence_reason);
        require(replay.state.completed_steps.size() == 4, "All 4 settlement steps must be completed");

        pqxx::read_transaction verify_tx(db.raw());
        auto res_count = workflow::database::exec_query(verify_tx, 
            "SELECT COUNT(*) FROM fund_reservations WHERE workflow_id = $1::uuid",
            pqxx::params{wf_id}
        )[0][0].as<int64_t>();
        auto set_count = workflow::database::exec_query(verify_tx, 
            "SELECT COUNT(*) FROM payment_settlements WHERE workflow_id = $1::uuid",
            pqxx::params{wf_id}
        )[0][0].as<int64_t>();
        auto inv_count = workflow::database::exec_query(verify_tx, 
            "SELECT COUNT(*) FROM invoices WHERE workflow_id = $1::uuid",
            pqxx::params{wf_id}
        )[0][0].as<int64_t>();
        auto idem_count = workflow::database::exec_query(verify_tx, 
            "SELECT COUNT(*) FROM idempotency_records WHERE workflow_id = $1::uuid",
            pqxx::params{wf_id}
        )[0][0].as<int64_t>();

        require(res_count == 1, "Expected exactly 1 fund_reservations row");
        require(set_count == 1, "Expected exactly 1 payment_settlements row");
        require(inv_count == 1, "Expected exactly 1 invoices row");
        require(idem_count == 4, "Expected exactly 4 idempotency_records rows");

        std::cout << "phase3_worker passed (wf_id=" << wf_id
                  << ", tx_ref=" << tx_ref
                  << ", digest=" << replay.state_digest << ")\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "phase3_worker failed: " << ex.what() << "\n";
        return 1;
    }
}
