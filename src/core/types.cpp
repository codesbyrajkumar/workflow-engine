#include "workflow/core/types.hpp"

#include <stdexcept>

namespace workflow::core {

std::string to_string(WorkflowStatus status) {
    switch (status) {
        case WorkflowStatus::CREATED: return "CREATED";
        case WorkflowStatus::RUNNING: return "RUNNING";
        case WorkflowStatus::WAITING: return "WAITING";
        case WorkflowStatus::WAITING_APPROVAL: return "WAITING_APPROVAL";
        case WorkflowStatus::COMPLETED: return "COMPLETED";
        case WorkflowStatus::FAILED: return "FAILED";
        case WorkflowStatus::CANCELLED: return "CANCELLED";
    }
    throw std::invalid_argument("Unknown WorkflowStatus");
}

WorkflowStatus workflow_status_from_string(const std::string& value) {
    if (value == "CREATED") return WorkflowStatus::CREATED;
    if (value == "RUNNING") return WorkflowStatus::RUNNING;
    if (value == "WAITING") return WorkflowStatus::WAITING;
    if (value == "WAITING_APPROVAL") return WorkflowStatus::WAITING_APPROVAL;
    if (value == "COMPLETED") return WorkflowStatus::COMPLETED;
    if (value == "FAILED") return WorkflowStatus::FAILED;
    if (value == "CANCELLED") return WorkflowStatus::CANCELLED;
    throw std::invalid_argument("Invalid WorkflowStatus string: " + value);
}

std::string to_string(TaskStatus status) {
    switch (status) {
        case TaskStatus::PENDING: return "PENDING";
        case TaskStatus::LEASED: return "LEASED";
        case TaskStatus::RUNNING: return "RUNNING";
        case TaskStatus::RETRY_SCHEDULED: return "RETRY_SCHEDULED";
        case TaskStatus::COMPLETED: return "COMPLETED";
        case TaskStatus::FAILED: return "FAILED";
        case TaskStatus::DEAD_LETTERED: return "DEAD_LETTERED";
        case TaskStatus::CANCELLED: return "CANCELLED";
    }
    throw std::invalid_argument("Unknown TaskStatus");
}

TaskStatus task_status_from_string(const std::string& value) {
    if (value == "PENDING") return TaskStatus::PENDING;
    if (value == "LEASED") return TaskStatus::LEASED;
    if (value == "RUNNING") return TaskStatus::RUNNING;
    if (value == "RETRY_SCHEDULED") return TaskStatus::RETRY_SCHEDULED;
    if (value == "COMPLETED") return TaskStatus::COMPLETED;
    if (value == "FAILED") return TaskStatus::FAILED;
    if (value == "DEAD_LETTERED") return TaskStatus::DEAD_LETTERED;
    if (value == "CANCELLED") return TaskStatus::CANCELLED;
    throw std::invalid_argument("Invalid TaskStatus string: " + value);
}

std::string to_string(EventType type) {
    switch (type) {
        case EventType::WORKFLOW_STARTED: return "WORKFLOW_STARTED";
        case EventType::ACTIVITY_SCHEDULED: return "ACTIVITY_SCHEDULED";
        case EventType::ACTIVITY_STARTED: return "ACTIVITY_STARTED";
        case EventType::ACTIVITY_COMPLETED: return "ACTIVITY_COMPLETED";
        case EventType::ACTIVITY_FAILED: return "ACTIVITY_FAILED";
        case EventType::RETRY_SCHEDULED: return "RETRY_SCHEDULED";
        case EventType::LEASE_EXPIRED: return "LEASE_EXPIRED";
        case EventType::TIMER_SCHEDULED: return "TIMER_SCHEDULED";
        case EventType::TIMER_FIRED: return "TIMER_FIRED";
        case EventType::APPROVAL_REQUESTED: return "APPROVAL_REQUESTED";
        case EventType::APPROVAL_GRANTED: return "APPROVAL_GRANTED";
        case EventType::APPROVAL_REJECTED: return "APPROVAL_REJECTED";
        case EventType::WORKFLOW_COMPLETED: return "WORKFLOW_COMPLETED";
        case EventType::WORKFLOW_FAILED: return "WORKFLOW_FAILED";
        case EventType::WORKFLOW_CANCELLED: return "WORKFLOW_CANCELLED";
    }
    throw std::invalid_argument("Unknown EventType");
}

EventType event_type_from_string(const std::string& value) {
    if (value == "WORKFLOW_STARTED") return EventType::WORKFLOW_STARTED;
    if (value == "ACTIVITY_SCHEDULED") return EventType::ACTIVITY_SCHEDULED;
    if (value == "ACTIVITY_STARTED") return EventType::ACTIVITY_STARTED;
    if (value == "ACTIVITY_COMPLETED") return EventType::ACTIVITY_COMPLETED;
    if (value == "ACTIVITY_FAILED") return EventType::ACTIVITY_FAILED;
    if (value == "RETRY_SCHEDULED") return EventType::RETRY_SCHEDULED;
    if (value == "LEASE_EXPIRED") return EventType::LEASE_EXPIRED;
    if (value == "TIMER_SCHEDULED") return EventType::TIMER_SCHEDULED;
    if (value == "TIMER_FIRED") return EventType::TIMER_FIRED;
    if (value == "APPROVAL_REQUESTED") return EventType::APPROVAL_REQUESTED;
    if (value == "APPROVAL_GRANTED") return EventType::APPROVAL_GRANTED;
    if (value == "APPROVAL_REJECTED") return EventType::APPROVAL_REJECTED;
    if (value == "WORKFLOW_COMPLETED") return EventType::WORKFLOW_COMPLETED;
    if (value == "WORKFLOW_FAILED") return EventType::WORKFLOW_FAILED;
    if (value == "WORKFLOW_CANCELLED") return EventType::WORKFLOW_CANCELLED;
    throw std::invalid_argument("Invalid EventType string: " + value);
}

std::string make_idempotency_key(
    const std::string& workflow_id,
    const std::string& step_id,
    int execution_index
) {
    return workflow_id + ":" + step_id + ":" + std::to_string(execution_index);
}

}
