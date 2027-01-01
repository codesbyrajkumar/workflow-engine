#include "workflow/replay/replay_engine.hpp"

#include "workflow/core/digest.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/state_machine.hpp"
#include "workflow/events/event_store.hpp"

#include <algorithm>
#include <map>
#include <stdexcept>

namespace workflow::replay {

namespace {

int find_step_index(const core::WorkflowDefinition& def, const std::string& step_id) {
    for (std::size_t i = 0; i < def.steps.size(); ++i) {
        if (def.steps[i].id == step_id) {
            return static_cast<int>(i);
        }
    }
    return -1;
}

}

std::string ReplayEngine::canonicalize_state(const core::WorkflowState& state) {
    nlohmann::json outputs = nlohmann::json::object();
    for (const auto& [step_id, out] : state.step_outputs) {
        outputs[step_id] = out;
    }

    nlohmann::json attempts = nlohmann::json::object();
    for (const auto& [step_id, count] : state.step_attempts) {
        attempts[step_id] = count;
    }

    nlohmann::json canonical = {
        {"completed_steps", state.completed_steps},
        {"current_step", state.current_step.has_value() ? nlohmann::json(*state.current_step) : nlohmann::json(nullptr)},
        {"definition_name", state.definition_name},
        {"definition_version", state.definition_version},
        {"final_result", state.final_result.has_value() ? *state.final_result : nlohmann::json(nullptr)},
        {"initial_input", state.initial_input},
        {"last_error", state.last_error.has_value() ? nlohmann::json(*state.last_error) : nlohmann::json(nullptr)},
        {"last_event_seq", state.last_event_seq},
        {"next_step_to_schedule", state.next_step_to_schedule.has_value() ? nlohmann::json(*state.next_step_to_schedule) : nlohmann::json(nullptr)},
        {"status", core::to_string(state.status)},
        {"step_attempts", attempts},
        {"step_outputs", outputs},
        {"workflow_id", state.workflow_id}
    };
    return canonical.dump();
}

std::string ReplayEngine::compute_state_digest(const core::WorkflowState& state) {
    return core::deterministic_digest_hex(canonicalize_state(state));
}

ReplayResult ReplayEngine::replay_pure(
    const std::string& workflow_id,
    const core::WorkflowDefinition& definition,
    const nlohmann::json& initial_input,
    const std::vector<core::WorkflowEvent>& events
) {
    if (events.empty()) {
        throw std::runtime_error("Cannot replay workflow with empty event history");
    }

    core::WorkflowState state;
    state.workflow_id = workflow_id;
    state.definition_name = definition.name;
    state.definition_version = definition.version;
    state.status = core::WorkflowStatus::CREATED;
    state.initial_input = initial_input;

    int64_t expected_seq = 1;
    for (const auto& ev : events) {
        if (ev.seq_no != expected_seq) {
            throw std::runtime_error(
                "Event sequence gap or out-of-order event: expected " +
                std::to_string(expected_seq) + ", got " + std::to_string(ev.seq_no)
            );
        }
        if (ev.definition_version != definition.version) {
            throw std::runtime_error(
                "Workflow definition version mismatch at seq " + std::to_string(ev.seq_no)
            );
        }

        switch (ev.event_type) {
            case core::EventType::WORKFLOW_STARTED: {
                engine::validate_workflow_transition(state.status, core::WorkflowStatus::RUNNING);
                state.status = core::WorkflowStatus::RUNNING;
                if (!definition.steps.empty()) {
                    state.next_step_to_schedule = definition.steps.front().id;
                }
                break;
            }
            case core::EventType::ACTIVITY_SCHEDULED: {
                if (engine::is_terminal_workflow_status(state.status)) {
                    throw std::runtime_error("ACTIVITY_SCHEDULED observed on terminal workflow");
                }
                if (!ev.step_id.has_value() || find_step_index(definition, *ev.step_id) < 0) {
                    throw std::runtime_error("ACTIVITY_SCHEDULED references unknown step");
                }
                state.current_step = *ev.step_id;
                state.next_step_to_schedule.reset();
                break;
            }
            case core::EventType::ACTIVITY_STARTED: {
                if (!ev.step_id.has_value() || find_step_index(definition, *ev.step_id) < 0) {
                    throw std::runtime_error("ACTIVITY_STARTED references unknown step");
                }
                state.current_step = *ev.step_id;
                if (ev.attempt.has_value()) {
                    state.step_attempts[*ev.step_id] = *ev.attempt;
                } else {
                    state.step_attempts[*ev.step_id] += 1;
                }
                break;
            }
            case core::EventType::ACTIVITY_COMPLETED: {
                if (engine::is_terminal_workflow_status(state.status)) {
                    throw std::runtime_error("ACTIVITY_COMPLETED observed on terminal workflow");
                }
                if (!ev.step_id.has_value()) {
                    throw std::runtime_error("ACTIVITY_COMPLETED missing step_id");
                }
                const int idx = find_step_index(definition, *ev.step_id);
                if (idx < 0) {
                    throw std::runtime_error("ACTIVITY_COMPLETED references unknown step: " + *ev.step_id);
                }
                if (std::find(state.completed_steps.begin(), state.completed_steps.end(), *ev.step_id) !=
                    state.completed_steps.end()) {
                    throw std::runtime_error("Duplicate ACTIVITY_COMPLETED for step: " + *ev.step_id);
                }
                state.completed_steps.push_back(*ev.step_id);
                if (ev.payload.contains("output")) {
                    state.step_outputs[*ev.step_id] = ev.payload["output"];
                } else {
                    state.step_outputs[*ev.step_id] = ev.payload;
                }
                state.current_step.reset();
                if (static_cast<std::size_t>(idx + 1) < definition.steps.size()) {
                    state.next_step_to_schedule = definition.steps[static_cast<std::size_t>(idx + 1)].id;
                } else {
                    state.next_step_to_schedule.reset();
                }
                break;
            }
            case core::EventType::ACTIVITY_FAILED: {
                if (ev.payload.contains("error") && ev.payload["error"].is_string()) {
                    state.last_error = ev.payload["error"].get<std::string>();
                }
                break;
            }
            case core::EventType::RETRY_SCHEDULED:
            case core::EventType::LEASE_EXPIRED:
            case core::EventType::TIMER_SCHEDULED:
            case core::EventType::TIMER_FIRED:
            case core::EventType::APPROVAL_REQUESTED:
            case core::EventType::APPROVAL_GRANTED:
            case core::EventType::APPROVAL_REJECTED:
                break;
            case core::EventType::WORKFLOW_COMPLETED: {
                engine::validate_workflow_transition(state.status, core::WorkflowStatus::COMPLETED);
                state.status = core::WorkflowStatus::COMPLETED;
                state.current_step.reset();
                state.next_step_to_schedule.reset();
                if (ev.payload.contains("result")) {
                    state.final_result = ev.payload["result"];
                } else {
                    state.final_result = ev.payload;
                }
                break;
            }
            case core::EventType::WORKFLOW_FAILED: {
                engine::validate_workflow_transition(state.status, core::WorkflowStatus::FAILED);
                state.status = core::WorkflowStatus::FAILED;
                state.current_step.reset();
                state.next_step_to_schedule.reset();
                if (ev.payload.contains("error") && ev.payload["error"].is_string()) {
                    state.last_error = ev.payload["error"].get<std::string>();
                }
                break;
            }
            case core::EventType::WORKFLOW_CANCELLED: {
                engine::validate_workflow_transition(state.status, core::WorkflowStatus::CANCELLED);
                state.status = core::WorkflowStatus::CANCELLED;
                state.current_step.reset();
                state.next_step_to_schedule.reset();
                break;
            }
        }

        state.last_event_seq = ev.seq_no;
        ++expected_seq;
    }

    ReplayResult result;
    result.state = std::move(state);
    result.canonical_json = canonicalize_state(result.state);
    result.state_digest = core::deterministic_digest_hex(result.canonical_json);
    result.matches_persisted_projection = true;
    return result;
}

ReplayResult ReplayEngine::replay_from_db(
    database::DatabaseConnection& db,
    const std::string& workflow_id
) {
    pqxx::read_transaction tx(db.raw());
    auto inst = workflow::database::exec_query(tx, 
        "SELECT definition_name, definition_version, status, input_json::text, "
        "last_event_seq, state_digest "
        "FROM workflow_instances WHERE workflow_id = $1::uuid",
        pqxx::params{workflow_id}
    );
    if (inst.empty()) {
        throw std::runtime_error("Workflow instance not found: " + workflow_id);
    }

    const std::string def_name = inst[0][0].as<std::string>();
    const int def_version = inst[0][1].as<int>();
    const std::string persisted_status = inst[0][2].as<std::string>();
    const nlohmann::json initial_input = nlohmann::json::parse(inst[0][3].as<std::string>());
    const int64_t persisted_seq = inst[0][4].as<int64_t>();
    const std::string persisted_digest = inst[0][5].as<std::string>();

    auto def_row = workflow::database::exec_query(tx, 
        "SELECT definition_json::text FROM workflow_definitions "
        "WHERE name = $1 AND version = $2",
        pqxx::params{def_name, def_version}
    );
    if (def_row.empty()) {
        throw std::runtime_error("Workflow definition missing for instance: " + workflow_id);
    }
    const auto definition = engine::parse_and_validate_definition(
        nlohmann::json::parse(def_row[0][0].as<std::string>())
    );

    events::EventStore store(db);
    const auto events = store.read_events_in_tx(tx, workflow_id);

    ReplayResult result = replay_pure(workflow_id, definition, initial_input, events);
    if (core::to_string(result.state.status) != persisted_status) {
        result.matches_persisted_projection = false;
        result.divergence_reason = "Status mismatch: replayed=" +
            core::to_string(result.state.status) + " persisted=" + persisted_status;
    } else if (result.state.last_event_seq != persisted_seq) {
        result.matches_persisted_projection = false;
        result.divergence_reason = "Sequence mismatch: replayed=" +
            std::to_string(result.state.last_event_seq) + " persisted=" + std::to_string(persisted_seq);
    } else if (!persisted_digest.empty() && result.state_digest != persisted_digest) {
        result.matches_persisted_projection = false;
        result.divergence_reason = "Digest mismatch: replayed=" +
            result.state_digest + " persisted=" + persisted_digest;
    }

    return result;
}

}
