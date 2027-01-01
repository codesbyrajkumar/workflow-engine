#pragma once

#include "workflow/database/query.hpp"

#include <cstdint>
#include <functional>
#include <map>
#include <nlohmann/json.hpp>
#include <pqxx/pqxx>
#include <stdexcept>
#include <string>

namespace workflow::activities {

class RetryableActivityError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class NonRetryableActivityError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct ActivityContext {
    std::string workflow_id;
    std::string task_id;
    std::string step_id;
    int execution_index{0};
    int attempt{1};
    int64_t fencing_token{1};
    std::string idempotency_key;
    nlohmann::json input = nlohmann::json::object();
    std::map<std::string, nlohmann::json> previous_outputs;
};

struct ActivityOutcome {
    nlohmann::json output = nlohmann::json::object();
    std::function<void(pqxx::work&, const ActivityContext&)> apply_side_effect;
};

using ActivityHandler = std::function<ActivityOutcome(const ActivityContext&)>;

class ActivityRegistry {
public:
    ActivityRegistry();

    bool has_activity(const std::string& name) const;
    ActivityOutcome execute(const std::string& name, const ActivityContext& ctx) const;

private:
    void register_defaults();
    std::map<std::string, ActivityHandler> handlers_;
};

}
