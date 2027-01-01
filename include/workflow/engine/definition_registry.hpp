#pragma once

#include "workflow/core/types.hpp"
#include "workflow/database/connection.hpp"

#include <filesystem>
#include <set>
#include <string>
#include <vector>

namespace workflow::engine {

const std::set<std::string>& allowlisted_activities();

core::WorkflowDefinition parse_and_validate_definition(const nlohmann::json& doc);
core::WorkflowDefinition load_definition_file(const std::filesystem::path& path);

class DefinitionRegistry {
public:
    explicit DefinitionRegistry(database::DatabaseConnection& db);

    core::WorkflowDefinition register_definition(const nlohmann::json& doc);
    core::WorkflowDefinition get_definition(const std::string& name, int version);
    std::vector<core::WorkflowDefinition> list_definitions();

private:
    database::DatabaseConnection& db_;
};

}
