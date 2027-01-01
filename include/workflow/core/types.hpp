#pragma once

#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <vector>

namespace workflow::core {

enum class WorkflowStatus {
    CREATED,
    RUNNING,
    WAITING,
    WAITING_APPROVAL,
    COMPLETED,
    FAILED,
    CANCELLED
};

enum class TaskStatus {
    PENDING,
    LEASED,
    RUNNING,
    RETRY_SCHEDULED,
    COMPLETED,
    FAILED,
    DEAD_LETTERED,
    CANCELLED
};

enum class EventType {
    WORKFLOW_STARTED,
    ACTIVITY_SCHEDULED,
    ACTIVITY_STARTED,
    ACTIVITY_COMPLETED,
    ACTIVITY_FAILED,
    RETRY_SCHEDULED,
    LEASE_EXPIRED,
    TIMER_SCHEDULED,
    TIMER_FIRED,
    APPROVAL_REQUESTED,
    APPROVAL_GRANTED,
    APPROVAL_REJECTED,
    WORKFLOW_COMPLETED,
    WORKFLOW_FAILED,
    WORKFLOW_CANCELLED
};

struct RetryPolicy {
    int max_attempts{3};
    int initial_backoff_ms{500};
    int max_backoff_ms{10000};
};

struct StepDefinition {
    std::string id;
    std::string activity;
    int timeout_seconds{30};
    RetryPolicy retry_policy;
};

struct WorkflowDefinition {
    std::string name;
    int version{1};
    std::vector<StepDefinition> steps;
    nlohmann::json raw_json;
    std::string definition_hash;
};

struct WorkflowEvent {
    int64_t event_id{0};
    std::string workflow_id;
    int64_t seq_no{0};
    EventType event_type{EventType::WORKFLOW_STARTED};
    int definition_version{1};
    std::optional<std::string> step_id;
    std::optional<int> attempt;
    nlohmann::json payload = nlohmann::json::object();
    std::string recorded_at;
};

struct WorkflowState {
    std::string workflow_id;
    std::string definition_name;
    int definition_version{0};
    WorkflowStatus status{WorkflowStatus::CREATED};
    int64_t last_event_seq{0};
    nlohmann::json initial_input = nlohmann::json::object();
    std::vector<std::string> completed_steps;
    std::map<std::string, nlohmann::json> step_outputs;
    std::map<std::string, int> step_attempts;
    std::optional<std::string> current_step;
    std::optional<std::string> next_step_to_schedule;
    std::optional<nlohmann::json> final_result;
    std::optional<std::string> last_error;
};

std::string to_string(WorkflowStatus status);
WorkflowStatus workflow_status_from_string(const std::string& value);

std::string to_string(TaskStatus status);
TaskStatus task_status_from_string(const std::string& value);

std::string to_string(EventType type);
EventType event_type_from_string(const std::string& value);

std::string make_idempotency_key(
    const std::string& workflow_id,
    const std::string& step_id,
    int execution_index = 0
);

}
