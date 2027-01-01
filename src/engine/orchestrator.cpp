#include "workflow/engine/orchestrator.hpp"

#include "workflow/core/uuid.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/state_machine.hpp"
#include "workflow/events/event_store.hpp"
#include "workflow/replay/replay_engine.hpp"

#include <stdexcept>

namespace workflow::engine {

WorkflowOrchestrator::WorkflowOrchestrator(database::DatabaseConnection& db) : db_(db) {}

std::string WorkflowOrchestrator::start_workflow(
    const std::string& definition_name,
    int definition_version,
    const nlohmann::json& input_json
) {
    if (!input_json.is_object()) {
        throw std::invalid_argument("Workflow input must be a JSON object");
    }

    DefinitionRegistry registry(db_);
    const auto def = registry.get_definition(definition_name, definition_version);

    const std::string workflow_id = core::generate_uuid_v4();
    const std::string task_id = core::generate_uuid_v4();
    const auto& first_step = def.steps.front();

    events::EventStore store(db_);
    pqxx::work tx(db_.raw());

    workflow::database::exec_query(tx, 
        "INSERT INTO workflow_instances "
        "(workflow_id, definition_name, definition_version, status, input_json, last_event_seq) "
        "VALUES ($1::uuid, $2, $3, 'RUNNING', $4::jsonb, 0)",
        pqxx::params{workflow_id, def.name, def.version, input_json.dump()}
    );

    store.append_event_in_tx(
        tx,
        workflow_id,
        core::EventType::WORKFLOW_STARTED,
        def.version,
        std::nullopt,
        std::nullopt,
        {{"input", input_json}}
    );

    store.append_event_in_tx(
        tx,
        workflow_id,
        core::EventType::ACTIVITY_SCHEDULED,
        def.version,
        first_step.id,
        std::nullopt,
        {{"activity", first_step.activity}, {"task_id", task_id}}
    );

    workflow::database::exec_query(tx, 
        "INSERT INTO workflow_tasks "
        "(task_id, workflow_id, step_id, execution_index, activity_type, input_json, status, "
        "attempt, max_attempts, initial_backoff_ms, max_backoff_ms, available_at) "
        "VALUES ($1::uuid, $2::uuid, $3, 0, $4, $5::jsonb, 'PENDING', 0, $6, $7, $8, NOW())",
        pqxx::params{
            task_id,
            workflow_id,
            first_step.id,
            first_step.activity,
            input_json.dump(),
            first_step.retry_policy.max_attempts,
            first_step.retry_policy.initial_backoff_ms,
            first_step.retry_policy.max_backoff_ms
        }
    );

    const auto events = store.read_events_in_tx(tx, workflow_id);
    const auto replayed = replay::ReplayEngine::replay_pure(workflow_id, def, input_json, events);
    workflow::database::exec_query(tx, 
        "UPDATE workflow_instances SET state_digest = $2, updated_at = NOW() WHERE workflow_id = $1::uuid",
        pqxx::params{workflow_id, replayed.state_digest}
    );

    tx.commit();
    return workflow_id;
}

WorkflowInstanceSummary WorkflowOrchestrator::get_workflow(const std::string& workflow_id) {
    pqxx::read_transaction tx(db_.raw());
    auto res = workflow::database::exec_query(tx, 
        "SELECT workflow_id::text, definition_name, definition_version, status, "
        "input_json::text, result_json::text, last_error, last_event_seq, "
        "state_digest, created_at::text, updated_at::text "
        "FROM workflow_instances WHERE workflow_id = $1::uuid",
        pqxx::params{workflow_id}
    );
    if (res.empty()) {
        throw std::runtime_error("Workflow instance not found: " + workflow_id);
    }

    const auto& row = res[0];
    WorkflowInstanceSummary summary;
    summary.workflow_id = row[0].as<std::string>();
    summary.definition_name = row[1].as<std::string>();
    summary.definition_version = row[2].as<int>();
    summary.status = core::workflow_status_from_string(row[3].as<std::string>());
    summary.input_json = nlohmann::json::parse(row[4].as<std::string>());
    if (!row[5].is_null()) {
        summary.result_json = nlohmann::json::parse(row[5].as<std::string>());
    }
    if (!row[6].is_null()) {
        summary.last_error = row[6].as<std::string>();
    }
    summary.last_event_seq = row[7].as<int64_t>();
    summary.state_digest = row[8].as<std::string>();
    summary.created_at = row[9].as<std::string>();
    summary.updated_at = row[10].as<std::string>();
    return summary;
}

std::vector<WorkflowInstanceSummary> WorkflowOrchestrator::list_workflows(int limit) {
    pqxx::read_transaction tx(db_.raw());
    auto res = workflow::database::exec_query(tx, 
        "SELECT workflow_id::text, definition_name, definition_version, status, "
        "input_json::text, result_json::text, last_error, last_event_seq, "
        "state_digest, created_at::text, updated_at::text "
        "FROM workflow_instances ORDER BY created_at DESC LIMIT $1",
        pqxx::params{limit}
    );

    std::vector<WorkflowInstanceSummary> items;
    items.reserve(res.size());
    for (const auto& row : res) {
        WorkflowInstanceSummary summary;
        summary.workflow_id = row[0].as<std::string>();
        summary.definition_name = row[1].as<std::string>();
        summary.definition_version = row[2].as<int>();
        summary.status = core::workflow_status_from_string(row[3].as<std::string>());
        summary.input_json = nlohmann::json::parse(row[4].as<std::string>());
        if (!row[5].is_null()) {
            summary.result_json = nlohmann::json::parse(row[5].as<std::string>());
        }
        if (!row[6].is_null()) {
            summary.last_error = row[6].as<std::string>();
        }
        summary.last_event_seq = row[7].as<int64_t>();
        summary.state_digest = row[8].as<std::string>();
        summary.created_at = row[9].as<std::string>();
        summary.updated_at = row[10].as<std::string>();
        items.push_back(std::move(summary));
    }
    return items;
}

bool WorkflowOrchestrator::cancel_workflow(const std::string& workflow_id, const std::string& reason) {
    events::EventStore store(db_);
    pqxx::work tx(db_.raw());

    auto row = workflow::database::exec_query(tx, 
        "SELECT definition_name, definition_version, status, input_json::text "
        "FROM workflow_instances WHERE workflow_id = $1::uuid FOR UPDATE",
        pqxx::params{workflow_id}
    );
    if (row.empty()) {
        throw std::runtime_error("Workflow instance not found: " + workflow_id);
    }

    const auto current_status = core::workflow_status_from_string(row[0][2].as<std::string>());
    if (is_terminal_workflow_status(current_status)) {
        tx.commit();
        return false;
    }

    const std::string def_name = row[0][0].as<std::string>();
    const int def_version = row[0][1].as<int>();
    const nlohmann::json input_json = nlohmann::json::parse(row[0][3].as<std::string>());

    workflow::database::exec_query(tx, 
        "UPDATE workflow_tasks "
        "SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL, updated_at = NOW() "
        "WHERE workflow_id = $1::uuid AND status IN ('PENDING', 'RETRY_SCHEDULED')",
        pqxx::params{workflow_id}
    );

    store.append_event_in_tx(
        tx,
        workflow_id,
        core::EventType::WORKFLOW_CANCELLED,
        def_version,
        std::nullopt,
        std::nullopt,
        {{"reason", reason}}
    );

    auto def_row = workflow::database::exec_query(tx, 
        "SELECT definition_json::text FROM workflow_definitions WHERE name = $1 AND version = $2",
        pqxx::params{def_name, def_version}
    );
    const auto def = parse_and_validate_definition(nlohmann::json::parse(def_row[0][0].as<std::string>()));
    const auto events = store.read_events_in_tx(tx, workflow_id);
    const auto replayed = replay::ReplayEngine::replay_pure(workflow_id, def, input_json, events);

    workflow::database::exec_query(tx, 
        "UPDATE workflow_instances "
        "SET status = 'CANCELLED', last_error = $2, state_digest = $3, updated_at = NOW() "
        "WHERE workflow_id = $1::uuid",
        pqxx::params{workflow_id, reason, replayed.state_digest}
    );

    tx.commit();
    return true;
}

}
