#include "workflow/core/config.hpp"
#include "workflow/core/uuid.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/database/migrator.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/events/event_store.hpp"
#include "workflow/replay/replay_engine.hpp"

#include <iostream>
#include <stdexcept>
#include <string>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("Integration assertion failed: " + message);
    }
}

}

int main() {
    try {
        const auto config = workflow::core::load_config("WORKFLOW_TEST_DB_URL");
        workflow::database::DatabaseConnection db(config.db_url);
        workflow::database::Migrator migrator(db);
        migrator.apply_directory(WORKFLOW_MIGRATIONS_DIR);

        workflow::engine::DefinitionRegistry registry(db);
        const auto file_def = workflow::engine::load_definition_file(WORKFLOW_SAMPLE_DEF);
        const auto registered = registry.register_definition(file_def.raw_json);
        const auto fetched = registry.get_definition(registered.name, registered.version);
        require(fetched.definition_hash == registered.definition_hash, "Definition hash must match");

        auto mutated = file_def.raw_json;
        mutated["steps"][0]["max_attempts"] = 9;
        bool immutable_rejected = false;
        try {
            registry.register_definition(mutated);
        } catch (const std::exception&) {
            immutable_rejected = true;
        }
        require(immutable_rejected, "Mutating an existing versioned definition must fail");

        const std::string wf_id = workflow::core::generate_uuid_v4();
        const nlohmann::json input = {{"transaction_ref", "TXN-" + wf_id.substr(0, 8)}, {"amount_paise", 500000}};

        workflow::events::EventStore store(db);
        {
            pqxx::work tx(db.raw());
            workflow::database::exec_query(tx, 
                "INSERT INTO workflow_instances "
                "(workflow_id, definition_name, definition_version, status, input_json, last_event_seq) "
                "VALUES ($1::uuid, $2, $3, 'CREATED', $4::jsonb, 0)",
                pqxx::params{wf_id, registered.name, registered.version, input.dump()}
            );
            const int64_t s1 = store.append_event_in_tx(
                tx, wf_id, workflow::core::EventType::WORKFLOW_STARTED, registered.version,
                std::nullopt, std::nullopt, {{"input", input}}
            );
            const int64_t s2 = store.append_event_in_tx(
                tx, wf_id, workflow::core::EventType::ACTIVITY_SCHEDULED, registered.version,
                "validate_payment", std::nullopt, nlohmann::json::object()
            );
            const int64_t s3 = store.append_event_in_tx(
                tx, wf_id, workflow::core::EventType::ACTIVITY_COMPLETED, registered.version,
                "validate_payment", 1, {{"output", {{"valid", true}}}}
            );
            require(s1 == 1 && s2 == 2 && s3 == 3, "Event sequence numbers must increment monotonically");

            workflow::database::exec_query(tx, 
                "UPDATE workflow_instances SET status = 'RUNNING', updated_at = NOW() "
                "WHERE workflow_id = $1::uuid",
                pqxx::params{wf_id}
            );
            tx.commit();
        }

        const auto replay_before = workflow::replay::ReplayEngine::replay_from_db(db, wf_id);
        require(replay_before.matches_persisted_projection, "Projection should match before digest write");
        require(replay_before.state.completed_steps.size() == 1, "One step must be completed");
        require(
            replay_before.state.next_step_to_schedule.has_value() &&
                *replay_before.state.next_step_to_schedule == "reserve_funds",
            "Next logical step must be reserve_funds"
        );

        {
            pqxx::work tx(db.raw());
            workflow::database::exec_query(tx, 
                "UPDATE workflow_instances SET state_digest = $2 WHERE workflow_id = $1::uuid",
                pqxx::params{wf_id, replay_before.state_digest}
            );
            tx.commit();
        }

        const auto replay_after = workflow::replay::ReplayEngine::replay_from_db(db, wf_id);
        require(replay_after.matches_persisted_projection, "Digest verification must match persisted digest");
        require(replay_after.state_digest == replay_before.state_digest, "Replay digest must be invariant");

        pqxx::read_transaction verify_tx(db.raw());
        auto effects = workflow::database::exec_query(verify_tx, 
            "SELECT COUNT(*) FROM side_effects WHERE workflow_id = $1::uuid",
            pqxx::params{wf_id}
        );
        require(effects[0][0].as<int64_t>() == 0, "Replay must never mutate side-effect tables");

        std::cout << "phase2_integration passed (workflow_id=" << wf_id
                  << ", digest=" << replay_after.state_digest << ")\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "phase2_integration failed: " << ex.what() << "\n";
        return 1;
    }
}
