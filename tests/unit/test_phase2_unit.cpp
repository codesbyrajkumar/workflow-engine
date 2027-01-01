#include "workflow/core/digest.hpp"
#include "workflow/core/types.hpp"
#include "workflow/core/uuid.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/state_machine.hpp"
#include "workflow/replay/replay_engine.hpp"

#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("Unit assertion failed: " + message);
    }
}

template <typename Fn>
void require_throws(Fn&& fn, const std::string& message) {
    bool threw = false;
    try {
        fn();
    } catch (const std::exception&) {
        threw = true;
    }
    if (!threw) {
        throw std::runtime_error("Expected exception was not thrown: " + message);
    }
}

nlohmann::json valid_settlement_json() {
    return {
        {"name", "payment_settlement"},
        {"version", 1},
        {"steps", {
            {{"id", "validate_payment"}, {"activity", "validate_payment"}, {"max_attempts", 3}},
            {{"id", "reserve_funds"}, {"activity", "reserve_funds"}, {"max_attempts", 3}},
            {{"id", "settle_payment"}, {"activity", "settle_payment"}, {"max_attempts", 5}},
            {{"id", "generate_invoice"}, {"activity", "generate_invoice"}, {"max_attempts", 3}}
        }}
    };
}

}

int main() {
    try {
        const auto def = workflow::engine::parse_and_validate_definition(valid_settlement_json());
        require(def.name == "payment_settlement", "Definition name mismatch");
        require(def.version == 1, "Definition version mismatch");
        require(def.steps.size() == 4, "Expected 4 steps");

        auto dup_steps = valid_settlement_json();
        dup_steps["steps"][1]["id"] = "validate_payment";
        require_throws(
            [&] { workflow::engine::parse_and_validate_definition(dup_steps); },
            "Duplicate step id must be rejected"
        );

        auto bad_activity = valid_settlement_json();
        bad_activity["steps"][0]["activity"] = "rm_rf_shell";
        require_throws(
            [&] { workflow::engine::parse_and_validate_definition(bad_activity); },
            "Unknown activity must be rejected"
        );

        auto bad_version = valid_settlement_json();
        bad_version["version"] = 0;
        require_throws(
            [&] { workflow::engine::parse_and_validate_definition(bad_version); },
            "Non-positive version must be rejected"
        );

        auto bad_retry = valid_settlement_json();
        bad_retry["steps"][0]["max_attempts"] = 0;
        require_throws(
            [&] { workflow::engine::parse_and_validate_definition(bad_retry); },
            "Invalid retry max_attempts must be rejected"
        );

        require(
            workflow::engine::can_transition_workflow(
                workflow::core::WorkflowStatus::CREATED,
                workflow::core::WorkflowStatus::RUNNING
            ),
            "CREATED -> RUNNING must be allowed"
        );
        require(
            !workflow::engine::can_transition_workflow(
                workflow::core::WorkflowStatus::COMPLETED,
                workflow::core::WorkflowStatus::RUNNING
            ),
            "Terminal COMPLETED workflow must not transition"
        );
        require(
            !workflow::engine::can_transition_task(
                workflow::core::TaskStatus::DEAD_LETTERED,
                workflow::core::TaskStatus::PENDING
            ),
            "Terminal DEAD_LETTERED task must not transition"
        );

        const std::string wf_id = workflow::core::generate_uuid_v4();
        require(wf_id.size() == 36, "UUID v4 length must be 36");
        const std::string key1 = workflow::core::make_idempotency_key(wf_id, "settle_payment", 0);
        const std::string key2 = workflow::core::make_idempotency_key(wf_id, "settle_payment", 0);
        require(key1 == key2, "Idempotency key must be deterministic");
        require(key1 == wf_id + ":settle_payment:0", "Idempotency key format mismatch");

        const nlohmann::json input = {{"transaction_ref", "TXN-1001"}, {"amount_paise", 250000}};
        std::vector<workflow::core::WorkflowEvent> events;

        auto push_ev = [&](int64_t seq, workflow::core::EventType type, std::optional<std::string> step,
                           std::optional<int> attempt, nlohmann::json payload) {
            workflow::core::WorkflowEvent ev;
            ev.workflow_id = wf_id;
            ev.seq_no = seq;
            ev.event_type = type;
            ev.definition_version = 1;
            ev.step_id = std::move(step);
            ev.attempt = attempt;
            ev.payload = std::move(payload);
            events.push_back(std::move(ev));
        };

        push_ev(1, workflow::core::EventType::WORKFLOW_STARTED, std::nullopt, std::nullopt, {{"input", input}});
        push_ev(2, workflow::core::EventType::ACTIVITY_SCHEDULED, "validate_payment", std::nullopt, nlohmann::json::object());
        push_ev(3, workflow::core::EventType::ACTIVITY_STARTED, "validate_payment", 1, nlohmann::json::object());
        push_ev(4, workflow::core::EventType::ACTIVITY_COMPLETED, "validate_payment", 1, {{"output", {{"valid", true}}}});
        push_ev(5, workflow::core::EventType::ACTIVITY_SCHEDULED, "reserve_funds", std::nullopt, nlohmann::json::object());
        push_ev(6, workflow::core::EventType::ACTIVITY_COMPLETED, "reserve_funds", 1, {{"output", {{"reserved", true}}}});
        push_ev(7, workflow::core::EventType::ACTIVITY_SCHEDULED, "settle_payment", std::nullopt, nlohmann::json::object());
        push_ev(8, workflow::core::EventType::ACTIVITY_COMPLETED, "settle_payment", 1, {{"output", {{"settled", true}}}});
        push_ev(9, workflow::core::EventType::ACTIVITY_SCHEDULED, "generate_invoice", std::nullopt, nlohmann::json::object());
        push_ev(10, workflow::core::EventType::ACTIVITY_COMPLETED, "generate_invoice", 1, {{"output", {{"invoice", "INV-1001"}}}});
        push_ev(11, workflow::core::EventType::WORKFLOW_COMPLETED, std::nullopt, std::nullopt, {{"result", {{"status", "SETTLED"}}}});

        const auto r1 = workflow::replay::ReplayEngine::replay_pure(wf_id, def, input, events);
        const auto r2 = workflow::replay::ReplayEngine::replay_pure(wf_id, def, input, events);
        require(r1.state.status == workflow::core::WorkflowStatus::COMPLETED, "Replayed workflow must be COMPLETED");
        require(r1.state.completed_steps.size() == 4, "All 4 steps must be recorded completed");
        require(r1.state_digest == r2.state_digest, "Replay digest must be deterministic");
        require(r1.canonical_json == r2.canonical_json, "Canonical JSON must be deterministic");

        auto gap_events = events;
        gap_events[3].seq_no = 99;
        require_throws(
            [&] { workflow::replay::ReplayEngine::replay_pure(wf_id, def, input, gap_events); },
            "Sequence gap must fail replay"
        );

        auto wrong_ver = events;
        wrong_ver[2].definition_version = 2;
        require_throws(
            [&] { workflow::replay::ReplayEngine::replay_pure(wf_id, def, input, wrong_ver); },
            "Version mismatch must fail replay"
        );

        auto after_terminal = events;
        push_ev(12, workflow::core::EventType::ACTIVITY_SCHEDULED, "validate_payment", std::nullopt, nlohmann::json::object());
        require_throws(
            [&] { workflow::replay::ReplayEngine::replay_pure(wf_id, def, input, events); },
            "Scheduling activity after WORKFLOW_COMPLETED must fail replay"
        );

        std::cout << "phase2_unit passed (digest=" << r1.state_digest << ")\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "phase2_unit failed: " << ex.what() << "\n";
        return 1;
    }
}
