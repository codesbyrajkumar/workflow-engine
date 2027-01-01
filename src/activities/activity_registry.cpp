#include "workflow/activities/activity_registry.hpp"

#include "workflow/core/uuid.hpp"

#include <chrono>
#include <thread>

namespace workflow::activities {

namespace {

void maybe_simulate_delay(const ActivityContext& ctx) {
    if (ctx.input.contains("simulated_delay_ms") && ctx.input["simulated_delay_ms"].is_number_integer()) {
        const int delay_ms = ctx.input["simulated_delay_ms"].get<int>();
        if (delay_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
        }
    }
}

std::string require_string_field(const nlohmann::json& obj, const std::string& key) {
    if (!obj.contains(key) || !obj[key].is_string() || obj[key].get<std::string>().empty()) {
        throw NonRetryableActivityError("Missing or invalid string field: " + key);
    }
    return obj[key].get<std::string>();
}

int64_t require_positive_paise(const nlohmann::json& obj, const std::string& key) {
    if (!obj.contains(key) || !obj[key].is_number_integer()) {
        throw NonRetryableActivityError("Missing or invalid integer field: " + key);
    }
    const int64_t val = obj[key].get<int64_t>();
    if (val <= 0) {
        throw NonRetryableActivityError("Monetary amount must be positive paise: " + key);
    }
    return val;
}

}

ActivityRegistry::ActivityRegistry() {
    register_defaults();
}

void ActivityRegistry::register_defaults() {
    handlers_["validate_payment"] = [](const ActivityContext& ctx) -> ActivityOutcome {
        maybe_simulate_delay(ctx);
        const std::string tx_ref = require_string_field(ctx.input, "transaction_ref");
        const std::string account_id = require_string_field(ctx.input, "account_id");
        const int64_t amount_paise = require_positive_paise(ctx.input, "amount_paise");

        ActivityOutcome outcome;
        outcome.output = {
            {"validated", true},
            {"transaction_ref", tx_ref},
            {"account_id", account_id},
            {"amount_paise", amount_paise}
        };
        outcome.apply_side_effect = [tx_ref, amount_paise](pqxx::work& tx, const ActivityContext& c) {
            const nlohmann::json payload = {
                {"transaction_ref", tx_ref},
                {"amount_paise", amount_paise},
                {"validated", true}
            };
            workflow::database::exec_query(tx, 
                "INSERT INTO side_effects (workflow_id, task_id, effect_type, idempotency_key, payload) "
                "VALUES ($1::uuid, $2::uuid, 'PAYMENT_VALIDATED', $3, $4::jsonb)",
                pqxx::params{c.workflow_id, c.task_id, c.idempotency_key, payload.dump()}
            );
        };
        return outcome;
    };

    handlers_["reserve_funds"] = [](const ActivityContext& ctx) -> ActivityOutcome {
        maybe_simulate_delay(ctx);
        const std::string tx_ref = require_string_field(ctx.input, "transaction_ref");
        const std::string account_id = require_string_field(ctx.input, "account_id");
        const int64_t amount_paise = require_positive_paise(ctx.input, "amount_paise");
        const std::string reservation_id = core::generate_uuid_v4();

        ActivityOutcome outcome;
        outcome.output = {
            {"reservation_id", reservation_id},
            {"transaction_ref", tx_ref},
            {"account_id", account_id},
            {"amount_paise", amount_paise},
            {"status", "RESERVED"}
        };
        outcome.apply_side_effect = [reservation_id, tx_ref, account_id, amount_paise](
                                        pqxx::work& tx,
                                        const ActivityContext& c
                                    ) {
            workflow::database::exec_query(tx, 
                "INSERT INTO fund_reservations "
                "(reservation_id, workflow_id, transaction_ref, account_id, amount_paise, idempotency_key) "
                "VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6)",
                pqxx::params{reservation_id, c.workflow_id, tx_ref, account_id, amount_paise, c.idempotency_key}
            );
            const nlohmann::json payload = {
                {"reservation_id", reservation_id},
                {"transaction_ref", tx_ref},
                {"amount_paise", amount_paise}
            };
            workflow::database::exec_query(tx, 
                "INSERT INTO side_effects (workflow_id, task_id, effect_type, idempotency_key, payload) "
                "VALUES ($1::uuid, $2::uuid, 'FUNDS_RESERVED', $3, $4::jsonb)",
                pqxx::params{c.workflow_id, c.task_id, c.idempotency_key, payload.dump()}
            );
        };
        return outcome;
    };

    handlers_["settle_payment"] = [](const ActivityContext& ctx) -> ActivityOutcome {
        maybe_simulate_delay(ctx);
        const std::string tx_ref = require_string_field(ctx.input, "transaction_ref");
        const std::string account_id = require_string_field(ctx.input, "account_id");
        const int64_t amount_paise = require_positive_paise(ctx.input, "amount_paise");
        const std::string settlement_id = core::generate_uuid_v4();

        ActivityOutcome outcome;
        outcome.output = {
            {"settlement_id", settlement_id},
            {"transaction_ref", tx_ref},
            {"account_id", account_id},
            {"amount_paise", amount_paise},
            {"status", "SETTLED"}
        };
        outcome.apply_side_effect = [settlement_id, tx_ref, account_id, amount_paise](
                                        pqxx::work& tx,
                                        const ActivityContext& c
                                    ) {
            workflow::database::exec_query(tx, 
                "INSERT INTO payment_settlements "
                "(settlement_id, workflow_id, transaction_ref, account_id, amount_paise, idempotency_key) "
                "VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6)",
                pqxx::params{settlement_id, c.workflow_id, tx_ref, account_id, amount_paise, c.idempotency_key}
            );
            const nlohmann::json payload = {
                {"settlement_id", settlement_id},
                {"transaction_ref", tx_ref},
                {"amount_paise", amount_paise}
            };
            workflow::database::exec_query(tx, 
                "INSERT INTO side_effects (workflow_id, task_id, effect_type, idempotency_key, payload) "
                "VALUES ($1::uuid, $2::uuid, 'PAYMENT_SETTLED', $3, $4::jsonb)",
                pqxx::params{c.workflow_id, c.task_id, c.idempotency_key, payload.dump()}
            );
        };
        return outcome;
    };

    handlers_["generate_invoice"] = [](const ActivityContext& ctx) -> ActivityOutcome {
        maybe_simulate_delay(ctx);
        const std::string tx_ref = require_string_field(ctx.input, "transaction_ref");
        const int64_t amount_paise = require_positive_paise(ctx.input, "amount_paise");
        const std::string invoice_id = core::generate_uuid_v4();
        const std::string invoice_number = "INV-" + tx_ref;

        ActivityOutcome outcome;
        outcome.output = {
            {"invoice_id", invoice_id},
            {"invoice_number", invoice_number},
            {"transaction_ref", tx_ref},
            {"amount_paise", amount_paise},
            {"status", "ISSUED"}
        };
        outcome.apply_side_effect = [invoice_id, tx_ref, invoice_number, amount_paise](
                                        pqxx::work& tx,
                                        const ActivityContext& c
                                    ) {
            workflow::database::exec_query(tx, 
                "INSERT INTO invoices "
                "(invoice_id, workflow_id, transaction_ref, invoice_number, amount_paise, idempotency_key) "
                "VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6)",
                pqxx::params{invoice_id, c.workflow_id, tx_ref, invoice_number, amount_paise, c.idempotency_key}
            );
            const nlohmann::json payload = {
                {"invoice_id", invoice_id},
                {"invoice_number", invoice_number},
                {"transaction_ref", tx_ref},
                {"amount_paise", amount_paise}
            };
            workflow::database::exec_query(tx, 
                "INSERT INTO side_effects (workflow_id, task_id, effect_type, idempotency_key, payload) "
                "VALUES ($1::uuid, $2::uuid, 'INVOICE_ISSUED', $3, $4::jsonb)",
                pqxx::params{c.workflow_id, c.task_id, c.idempotency_key, payload.dump()}
            );
        };
        return outcome;
    };

    handlers_["create_audit_record"] = [](const ActivityContext& ctx) -> ActivityOutcome {
        maybe_simulate_delay(ctx);
        ActivityOutcome outcome;
        outcome.output = {{"audited", true}, {"step_id", ctx.step_id}};
        outcome.apply_side_effect = [](pqxx::work& tx, const ActivityContext& c) {
            const nlohmann::json payload = {{"step_id", c.step_id}, {"audited", true}};
            workflow::database::exec_query(tx, 
                "INSERT INTO side_effects (workflow_id, task_id, effect_type, idempotency_key, payload) "
                "VALUES ($1::uuid, $2::uuid, 'AUDIT_RECORD', $3, $4::jsonb)",
                pqxx::params{c.workflow_id, c.task_id, c.idempotency_key, payload.dump()}
            );
        };
        return outcome;
    };

    handlers_["always_fail_activity"] = [](const ActivityContext& ctx) -> ActivityOutcome {
        maybe_simulate_delay(ctx);
        throw RetryableActivityError("Injected deterministic failure on attempt " + std::to_string(ctx.attempt));
    };
}

bool ActivityRegistry::has_activity(const std::string& name) const {
    return handlers_.find(name) != handlers_.end();
}

ActivityOutcome ActivityRegistry::execute(const std::string& name, const ActivityContext& ctx) const {
    const auto it = handlers_.find(name);
    if (it == handlers_.end()) {
        throw NonRetryableActivityError("Unregistered activity: " + name);
    }
    return it->second(ctx);
}

}
