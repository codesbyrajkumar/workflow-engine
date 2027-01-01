#include "workflow/engine/state_machine.hpp"

#include <stdexcept>

namespace workflow::engine {

bool is_terminal_workflow_status(core::WorkflowStatus status) {
    return status == core::WorkflowStatus::COMPLETED ||
           status == core::WorkflowStatus::FAILED ||
           status == core::WorkflowStatus::CANCELLED;
}

bool is_terminal_task_status(core::TaskStatus status) {
    return status == core::TaskStatus::COMPLETED ||
           status == core::TaskStatus::FAILED ||
           status == core::TaskStatus::DEAD_LETTERED ||
           status == core::TaskStatus::CANCELLED;
}

bool can_transition_workflow(core::WorkflowStatus from, core::WorkflowStatus to) {
    if (is_terminal_workflow_status(from)) {
        return false;
    }

    switch (from) {
        case core::WorkflowStatus::CREATED:
            return to == core::WorkflowStatus::RUNNING ||
                   to == core::WorkflowStatus::CANCELLED ||
                   to == core::WorkflowStatus::FAILED;
        case core::WorkflowStatus::RUNNING:
            return to == core::WorkflowStatus::WAITING ||
                   to == core::WorkflowStatus::WAITING_APPROVAL ||
                   to == core::WorkflowStatus::COMPLETED ||
                   to == core::WorkflowStatus::FAILED ||
                   to == core::WorkflowStatus::CANCELLED;
        case core::WorkflowStatus::WAITING:
        case core::WorkflowStatus::WAITING_APPROVAL:
            return to == core::WorkflowStatus::RUNNING ||
                   to == core::WorkflowStatus::FAILED ||
                   to == core::WorkflowStatus::CANCELLED;
        case core::WorkflowStatus::COMPLETED:
        case core::WorkflowStatus::FAILED:
        case core::WorkflowStatus::CANCELLED:
            return false;
    }
    return false;
}

bool can_transition_task(core::TaskStatus from, core::TaskStatus to) {
    if (is_terminal_task_status(from)) {
        return false;
    }

    switch (from) {
        case core::TaskStatus::PENDING:
            return to == core::TaskStatus::LEASED ||
                   to == core::TaskStatus::CANCELLED;
        case core::TaskStatus::LEASED:
            return to == core::TaskStatus::RUNNING ||
                   to == core::TaskStatus::COMPLETED ||
                   to == core::TaskStatus::RETRY_SCHEDULED ||
                   to == core::TaskStatus::FAILED ||
                   to == core::TaskStatus::DEAD_LETTERED ||
                   to == core::TaskStatus::CANCELLED;
        case core::TaskStatus::RUNNING:
            return to == core::TaskStatus::COMPLETED ||
                   to == core::TaskStatus::RETRY_SCHEDULED ||
                   to == core::TaskStatus::FAILED ||
                   to == core::TaskStatus::DEAD_LETTERED ||
                   to == core::TaskStatus::CANCELLED;
        case core::TaskStatus::RETRY_SCHEDULED:
            return to == core::TaskStatus::LEASED ||
                   to == core::TaskStatus::DEAD_LETTERED ||
                   to == core::TaskStatus::CANCELLED;
        case core::TaskStatus::COMPLETED:
        case core::TaskStatus::FAILED:
        case core::TaskStatus::DEAD_LETTERED:
        case core::TaskStatus::CANCELLED:
            return false;
    }
    return false;
}

void validate_workflow_transition(core::WorkflowStatus from, core::WorkflowStatus to) {
    if (!can_transition_workflow(from, to)) {
        throw std::runtime_error(
            "Invalid workflow transition: " + core::to_string(from) + " -> " + core::to_string(to)
        );
    }
}

void validate_task_transition(core::TaskStatus from, core::TaskStatus to) {
    if (!can_transition_task(from, to)) {
        throw std::runtime_error(
            "Invalid task transition: " + core::to_string(from) + " -> " + core::to_string(to)
        );
    }
}

}
