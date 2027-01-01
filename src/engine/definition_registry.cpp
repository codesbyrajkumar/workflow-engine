#include "workflow/engine/definition_registry.hpp"

#include "workflow/core/digest.hpp"

#include <fstream>
#include <stdexcept>

namespace workflow::engine {

const std::set<std::string>& allowlisted_activities() {
    static const std::set<std::string> kAllowed = {
        "validate_payment",
        "reserve_funds",
        "settle_payment",
        "generate_invoice",
        "create_audit_record",
        "validate_document",
        "create_customer_record",
        "create_incident_ticket",
        "update_incident_status",
        "generate_report",
        "always_fail_activity"
    };
    return kAllowed;
}

core::WorkflowDefinition parse_and_validate_definition(const nlohmann::json& doc) {
    if (!doc.is_object()) {
        throw std::invalid_argument("Workflow definition must be a JSON object");
    }
    if (!doc.contains("name") || !doc["name"].is_string() || doc["name"].get<std::string>().empty()) {
        throw std::invalid_argument("Workflow definition requires non-empty string 'name'");
    }
    if (!doc.contains("version") || !doc["version"].is_number_integer()) {
        throw std::invalid_argument("Workflow definition requires integer 'version'");
    }
    const int version = doc["version"].get<int>();
    if (version <= 0) {
        throw std::invalid_argument("Workflow version must be positive");
    }
    if (!doc.contains("steps") || !doc["steps"].is_array() || doc["steps"].empty()) {
        throw std::invalid_argument("Workflow definition requires non-empty 'steps' array");
    }
    if (doc["steps"].size() > 64) {
        throw std::invalid_argument("Workflow definition exceeds maximum allowed step count");
    }

    core::WorkflowDefinition def;
    def.name = doc["name"].get<std::string>();
    def.version = version;

    std::set<std::string> seen_step_ids;
    const auto& allowed = allowlisted_activities();

    for (const auto& step_json : doc["steps"]) {
        if (!step_json.is_object()) {
            throw std::invalid_argument("Each workflow step must be a JSON object");
        }
        if (!step_json.contains("id") || !step_json["id"].is_string() || step_json["id"].get<std::string>().empty()) {
            throw std::invalid_argument("Each step requires non-empty string 'id'");
        }
        if (!step_json.contains("activity") || !step_json["activity"].is_string()) {
            throw std::invalid_argument("Each step requires string 'activity'");
        }

        core::StepDefinition step;
        step.id = step_json["id"].get<std::string>();
        step.activity = step_json["activity"].get<std::string>();

        if (!seen_step_ids.insert(step.id).second) {
            throw std::invalid_argument("Duplicate step identifier: " + step.id);
        }
        if (allowed.find(step.activity) == allowed.end()) {
            throw std::invalid_argument("Unknown or disallowed activity: " + step.activity);
        }

        if (step_json.contains("timeout_seconds")) {
            if (!step_json["timeout_seconds"].is_number_integer()) {
                throw std::invalid_argument("Step timeout_seconds must be an integer");
            }
            step.timeout_seconds = step_json["timeout_seconds"].get<int>();
            if (step.timeout_seconds <= 0) {
                throw std::invalid_argument("Step timeout_seconds must be positive");
            }
        }

        if (step_json.contains("max_attempts")) {
            if (!step_json["max_attempts"].is_number_integer()) {
                throw std::invalid_argument("Step max_attempts must be an integer");
            }
            step.retry_policy.max_attempts = step_json["max_attempts"].get<int>();
        }
        if (step_json.contains("initial_backoff_ms")) {
            if (!step_json["initial_backoff_ms"].is_number_integer()) {
                throw std::invalid_argument("Step initial_backoff_ms must be an integer");
            }
            step.retry_policy.initial_backoff_ms = step_json["initial_backoff_ms"].get<int>();
        }
        if (step_json.contains("max_backoff_ms")) {
            if (!step_json["max_backoff_ms"].is_number_integer()) {
                throw std::invalid_argument("Step max_backoff_ms must be an integer");
            }
            step.retry_policy.max_backoff_ms = step_json["max_backoff_ms"].get<int>();
        }

        if (step.retry_policy.max_attempts <= 0 || step.retry_policy.max_attempts > 20) {
            throw std::invalid_argument("Invalid max_attempts for step: " + step.id);
        }
        if (step.retry_policy.initial_backoff_ms < 0) {
            throw std::invalid_argument("Negative initial_backoff_ms for step: " + step.id);
        }
        if (step.retry_policy.max_backoff_ms < step.retry_policy.initial_backoff_ms) {
            throw std::invalid_argument("max_backoff_ms must be >= initial_backoff_ms for step: " + step.id);
        }

        def.steps.push_back(std::move(step));
    }

    def.raw_json = doc;
    def.definition_hash = core::deterministic_digest_hex(doc.dump());
    return def;
}

core::WorkflowDefinition load_definition_file(const std::filesystem::path& path) {
    std::ifstream input(path);
    if (!input.is_open()) {
        throw std::runtime_error("Unable to open workflow definition file: " + path.string());
    }
    nlohmann::json doc;
    input >> doc;
    return parse_and_validate_definition(doc);
}

DefinitionRegistry::DefinitionRegistry(database::DatabaseConnection& db) : db_(db) {}

core::WorkflowDefinition DefinitionRegistry::register_definition(const nlohmann::json& doc) {
    core::WorkflowDefinition def = parse_and_validate_definition(doc);
    const std::string canonical_json = def.raw_json.dump();

    pqxx::work tx(db_.raw());
    auto existing = workflow::database::exec_query(tx, 
        "SELECT definition_hash FROM workflow_definitions WHERE name = $1 AND version = $2",
        pqxx::params{def.name, def.version}
    );

    if (!existing.empty()) {
        const std::string existing_hash = existing[0][0].as<std::string>();
        if (existing_hash != def.definition_hash) {
            throw std::runtime_error(
                "Immutable definition conflict for " + def.name + " v" + std::to_string(def.version)
            );
        }
        tx.commit();
        return def;
    }

    workflow::database::exec_query(tx, 
        "INSERT INTO workflow_definitions (name, version, definition_json, definition_hash) "
        "VALUES ($1, $2, $3::jsonb, $4)",
        pqxx::params{def.name, def.version, canonical_json, def.definition_hash}
    );
    tx.commit();
    return def;
}

core::WorkflowDefinition DefinitionRegistry::get_definition(const std::string& name, int version) {
    pqxx::read_transaction tx(db_.raw());
    auto res = workflow::database::exec_query(tx, 
        "SELECT definition_json::text, definition_hash "
        "FROM workflow_definitions WHERE name = $1 AND version = $2",
        pqxx::params{name, version}
    );

    if (res.empty()) {
        throw std::runtime_error(
            "Workflow definition not found: " + name + " v" + std::to_string(version)
        );
    }

    const auto parsed = nlohmann::json::parse(res[0][0].as<std::string>());
    core::WorkflowDefinition def = parse_and_validate_definition(parsed);
    def.definition_hash = res[0][1].as<std::string>();
    return def;
}

std::vector<core::WorkflowDefinition> DefinitionRegistry::list_definitions() {
    pqxx::read_transaction tx(db_.raw());
    auto res = tx.exec(
        "SELECT definition_json::text, definition_hash "
        "FROM workflow_definitions ORDER BY name ASC, version ASC"
    );

    std::vector<core::WorkflowDefinition> defs;
    defs.reserve(res.size());
    for (const auto& row : res) {
        auto def = parse_and_validate_definition(nlohmann::json::parse(row[0].as<std::string>()));
        def.definition_hash = row[1].as<std::string>();
        defs.push_back(std::move(def));
    }
    return defs;
}

}
