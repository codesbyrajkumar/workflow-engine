#pragma once

#include "workflow/core/types.hpp"

namespace workflow::engine {

bool is_terminal_workflow_status(core::WorkflowStatus status);
bool is_terminal_task_status(core::TaskStatus status);

bool can_transition_workflow(core::WorkflowStatus from, core::WorkflowStatus to);
bool can_transition_task(core::TaskStatus from, core::TaskStatus to);

void validate_workflow_transition(core::WorkflowStatus from, core::WorkflowStatus to);
void validate_task_transition(core::TaskStatus from, core::TaskStatus to);

}
