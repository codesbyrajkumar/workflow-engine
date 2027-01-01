#pragma once

#include "workflow/core/types.hpp"
#include "workflow/database/connection.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace workflow::scheduler {

struct ClaimedTask {
    std::string task_id;
    std::string workflow_id;
    std::string definition_name;
    int definition_version{1};
    std::string step_id;
    int execution_index{0};
    std::string activity_type;
    nlohmann::json input_json = nlohmann::json::object();
    std::map<std::string, nlohmann::json> previous_outputs;
    int attempt{0};
    int max_attempts{3};
    int initial_backoff_ms{500};
    int max_backoff_ms{10000};
    int64_t fencing_token{0};
};

class TaskQueue {
public:
    explicit TaskQueue(database::DatabaseConnection& db);

    void register_worker(const std::string& worker_id, const std::string& hostname, int pid);
    void heartbeat_worker(const std::string& worker_id);
    void mark_worker_stopped(const std::string& worker_id);

    std::optional<ClaimedTask> claim_next_task(
        const std::string& worker_id,
        int lease_seconds
    );

    bool renew_task_lease(
        const std::string& task_id,
        const std::string& worker_id,
        int64_t fencing_token,
        int lease_seconds
    );

private:
    database::DatabaseConnection& db_;
};

}
