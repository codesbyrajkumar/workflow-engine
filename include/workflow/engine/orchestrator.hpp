#pragma once

#include "workflow/core/types.hpp"
#include "workflow/database/connection.hpp"

#include <optional>
#include <string>
#include <vector>

namespace workflow::engine {

struct WorkflowInstanceSummary {
    std::string workflow_id;
    std::string definition_name;
    int definition_version{0};
    core::WorkflowStatus status{core::WorkflowStatus::CREATED};
    nlohmann::json input_json = nlohmann::json::object();
    std::optional<nlohmann::json> result_json;
    std::optional<std::string> last_error;
    int64_t last_event_seq{0};
    std::string state_digest;
    std::string created_at;
    std::string updated_at;
};

class WorkflowOrchestrator {
public:
    explicit WorkflowOrchestrator(database::DatabaseConnection& db);

    std::string start_workflow(
        const std::string& definition_name,
        int definition_version,
        const nlohmann::json& input_json
    );

    WorkflowInstanceSummary get_workflow(const std::string& workflow_id);
    std::vector<WorkflowInstanceSummary> list_workflows(int limit = 100);
    bool cancel_workflow(const std::string& workflow_id, const std::string& reason = "Cancelled by user");

private:
    database::DatabaseConnection& db_;
};

}
