#pragma once

#include "workflow/core/types.hpp"
#include "workflow/database/connection.hpp"

#include <string>
#include <vector>

namespace workflow::replay {

struct ReplayResult {
    core::WorkflowState state;
    std::string canonical_json;
    std::string state_digest;
    bool matches_persisted_projection{true};
    std::string divergence_reason;
};

class ReplayEngine {
public:
    static std::string canonicalize_state(const core::WorkflowState& state);
    static std::string compute_state_digest(const core::WorkflowState& state);

    static ReplayResult replay_pure(
        const std::string& workflow_id,
        const core::WorkflowDefinition& definition,
        const nlohmann::json& initial_input,
        const std::vector<core::WorkflowEvent>& events
    );

    static ReplayResult replay_from_db(
        database::DatabaseConnection& db,
        const std::string& workflow_id
    );
};

}
