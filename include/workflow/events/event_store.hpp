#pragma once

#include "workflow/core/types.hpp"
#include "workflow/database/connection.hpp"

#include <optional>
#include <pqxx/pqxx>
#include <string>
#include <vector>

namespace workflow::events {

class EventStore {
public:
    explicit EventStore(database::DatabaseConnection& db);

    int64_t append_event_in_tx(
        pqxx::work& tx,
        const std::string& workflow_id,
        core::EventType event_type,
        int definition_version,
        const std::optional<std::string>& step_id,
        const std::optional<int>& attempt,
        const nlohmann::json& payload
    );

    std::vector<core::WorkflowEvent> read_events(const std::string& workflow_id);
    std::vector<core::WorkflowEvent> read_events_in_tx(
        pqxx::transaction_base& tx,
        const std::string& workflow_id
    );

private:
    database::DatabaseConnection& db_;
};

}
