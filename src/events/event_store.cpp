#include "workflow/events/event_store.hpp"

#include <stdexcept>

namespace workflow::events {

EventStore::EventStore(database::DatabaseConnection& db) : db_(db) {}

int64_t EventStore::append_event_in_tx(
    pqxx::work& tx,
    const std::string& workflow_id,
    core::EventType event_type,
    int definition_version,
    const std::optional<std::string>& step_id,
    const std::optional<int>& attempt,
    const nlohmann::json& payload
) {
    auto lock_res = workflow::database::exec_query(tx, 
        "SELECT last_event_seq FROM workflow_instances WHERE workflow_id = $1::uuid FOR UPDATE",
        pqxx::params{workflow_id}
    );
    if (lock_res.empty()) {
        throw std::runtime_error("Workflow instance not found for event append: " + workflow_id);
    }

    const int64_t next_seq = lock_res[0][0].as<int64_t>() + 1;
    workflow::database::exec_query(tx, 
        "INSERT INTO workflow_events "
        "(workflow_id, seq_no, event_type, definition_version, step_id, attempt, payload) "
        "VALUES ($1::uuid, $2, $3, $4, $5, $6, $7::jsonb)",
        pqxx::params{
            workflow_id,
            next_seq,
            core::to_string(event_type),
            definition_version,
            step_id,
            attempt,
            payload.dump()
        }
    );

    workflow::database::exec_query(tx, 
        "UPDATE workflow_instances "
        "SET last_event_seq = $2, updated_at = NOW() "
        "WHERE workflow_id = $1::uuid",
        pqxx::params{workflow_id, next_seq}
    );

    return next_seq;
}

std::vector<core::WorkflowEvent> EventStore::read_events_in_tx(
    pqxx::transaction_base& tx,
    const std::string& workflow_id
) {
    auto res = workflow::database::exec_query(tx, 
        "SELECT event_id, workflow_id::text, seq_no, event_type, definition_version, "
        "step_id, attempt, payload::text, recorded_at::text "
        "FROM workflow_events "
        "WHERE workflow_id = $1::uuid "
        "ORDER BY seq_no ASC",
        pqxx::params{workflow_id}
    );

    std::vector<core::WorkflowEvent> events;
    events.reserve(res.size());
    for (const auto& row : res) {
        core::WorkflowEvent ev;
        ev.event_id = row[0].as<int64_t>();
        ev.workflow_id = row[1].as<std::string>();
        ev.seq_no = row[2].as<int64_t>();
        ev.event_type = core::event_type_from_string(row[3].as<std::string>());
        ev.definition_version = row[4].as<int>();
        if (!row[5].is_null()) {
            ev.step_id = row[5].as<std::string>();
        }
        if (!row[6].is_null()) {
            ev.attempt = row[6].as<int>();
        }
        ev.payload = nlohmann::json::parse(row[7].as<std::string>());
        ev.recorded_at = row[8].as<std::string>();
        events.push_back(std::move(ev));
    }
    return events;
}

std::vector<core::WorkflowEvent> EventStore::read_events(const std::string& workflow_id) {
    pqxx::read_transaction tx(db_.raw());
    return read_events_in_tx(tx, workflow_id);
}

}
