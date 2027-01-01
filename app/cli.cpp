#include "workflow/core/config.hpp"
#include "workflow/core/types.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/database/migrator.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/orchestrator.hpp"
#include "workflow/events/event_store.hpp"
#include "workflow/metrics/metrics_collector.hpp"
#include "workflow/recovery/recovery_manager.hpp"
#include "workflow/replay/replay_engine.hpp"

#include <iostream>
#include <nlohmann/json.hpp>
#include <string>
#include <vector>

namespace {

void print_usage() {
    std::cout << "Usage: workflow-cli <command> [options]\n"
              << "Commands:\n"
              << "  migrate [--dir PATH] [--db-url URL]\n"
              << "  register --file PATH [--db-url URL]\n"
              << "  start --name NAME [--version N] --input JSON [--db-url URL]\n"
              << "  status --id UUID [--db-url URL]\n"
              << "  history --id UUID [--db-url URL]\n"
              << "  replay --id UUID [--db-url URL]\n"
              << "  workers [--db-url URL]\n"
              << "  tasks [--workflow-id UUID] [--db-url URL]\n"
              << "  cancel --id UUID [--reason TEXT] [--db-url URL]\n"
              << "  recover [--db-url URL]\n"
              << "  metrics [--db-url URL]\n";
}

std::string get_opt(const std::vector<std::string>& args, const std::string& flag, const std::string& fallback = "") {
    for (std::size_t i = 0; i + 1 < args.size(); ++i) {
        if (args[i] == flag) {
            return args[i + 1];
        }
    }
    return fallback;
}

std::string resolve_db_url(const std::vector<std::string>& args) {
    const std::string from_flag = get_opt(args, "--db-url", "");
    if (!from_flag.empty()) {
        return from_flag;
    }
    return workflow::core::load_config("WORKFLOW_DB_URL").db_url;
}

}

int main(int argc, char** argv) {
    if (argc < 2) {
        print_usage();
        return 1;
    }

    const std::string cmd = argv[1];
    std::vector<std::string> args;
    for (int i = 2; i < argc; ++i) {
        args.emplace_back(argv[i]);
    }

    try {
        const std::string db_url = resolve_db_url(args);
        workflow::database::DatabaseConnection db(db_url);

        if (cmd == "migrate") {
            const std::string dir = get_opt(args, "--dir", WORKFLOW_MIGRATIONS_DIR);
            workflow::database::Migrator migrator(db);
            const auto summary = migrator.apply_directory(dir);
            nlohmann::json out = {
                {"applied", summary.applied},
                {"skipped", summary.skipped}
            };
            std::cout << out.dump(2) << "\n";
            return 0;
        }

        if (cmd == "register") {
            const std::string file = get_opt(args, "--file");
            if (file.empty()) {
                throw std::invalid_argument("register requires --file PATH");
            }
            const auto parsed = workflow::engine::load_definition_file(file);
            workflow::engine::DefinitionRegistry reg(db);
            const auto saved = reg.register_definition(parsed.raw_json);
            nlohmann::json out = {
                {"name", saved.name},
                {"version", saved.version},
                {"definition_hash", saved.definition_hash},
                {"steps", saved.steps.size()}
            };
            std::cout << out.dump(2) << "\n";
            return 0;
        }

        if (cmd == "start") {
            const std::string name = get_opt(args, "--name");
            const int version = std::stoi(get_opt(args, "--version", "1"));
            const std::string input_raw = get_opt(args, "--input", "{}");
            if (name.empty()) {
                throw std::invalid_argument("start requires --name NAME");
            }
            workflow::engine::WorkflowOrchestrator orch(db);
            const std::string wf_id = orch.start_workflow(name, version, nlohmann::json::parse(input_raw));
            nlohmann::json out = {
                {"workflow_id", wf_id},
                {"definition_name", name},
                {"definition_version", version},
                {"status", "RUNNING"}
            };
            std::cout << out.dump(2) << "\n";
            return 0;
        }

        if (cmd == "status") {
            const std::string id = get_opt(args, "--id");
            if (id.empty()) {
                throw std::invalid_argument("status requires --id UUID");
            }
            workflow::engine::WorkflowOrchestrator orch(db);
            const auto s = orch.get_workflow(id);
            nlohmann::json out = {
                {"workflow_id", s.workflow_id},
                {"definition_name", s.definition_name},
                {"definition_version", s.definition_version},
                {"status", workflow::core::to_string(s.status)},
                {"last_event_seq", s.last_event_seq},
                {"state_digest", s.state_digest},
                {"result", s.result_json.has_value() ? *s.result_json : nlohmann::json(nullptr)},
                {"last_error", s.last_error.has_value() ? nlohmann::json(*s.last_error) : nlohmann::json(nullptr)}
            };
            std::cout << out.dump(2) << "\n";
            return 0;
        }

        if (cmd == "history") {
            const std::string id = get_opt(args, "--id");
            if (id.empty()) {
                throw std::invalid_argument("history requires --id UUID");
            }
            workflow::events::EventStore store(db);
            const auto events = store.read_events(id);
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& ev : events) {
                arr.push_back({
                    {"seq_no", ev.seq_no},
                    {"event_type", workflow::core::to_string(ev.event_type)},
                    {"step_id", ev.step_id.has_value() ? nlohmann::json(*ev.step_id) : nlohmann::json(nullptr)},
                    {"attempt", ev.attempt.has_value() ? nlohmann::json(*ev.attempt) : nlohmann::json(nullptr)},
                    {"payload", ev.payload},
                    {"recorded_at", ev.recorded_at}
                });
            }
            std::cout << arr.dump(2) << "\n";
            return 0;
        }

        if (cmd == "replay") {
            const std::string id = get_opt(args, "--id");
            if (id.empty()) {
                throw std::invalid_argument("replay requires --id UUID");
            }
            const auto result = workflow::replay::ReplayEngine::replay_from_db(db, id);
            nlohmann::json out = {
                {"workflow_id", id},
                {"status", workflow::core::to_string(result.state.status)},
                {"last_event_seq", result.state.last_event_seq},
                {"completed_steps", result.state.completed_steps},
                {"state_digest", result.state_digest},
                {"matches_persisted_projection", result.matches_persisted_projection},
                {"divergence_reason", result.divergence_reason}
            };
            std::cout << out.dump(2) << "\n";
            return result.matches_persisted_projection ? 0 : 2;
        }

        if (cmd == "workers") {
            pqxx::read_transaction tx(db.raw());
            auto rows = tx.exec(
                "SELECT worker_id, hostname, pid, status, last_heartbeat_at::text "
                "FROM workers ORDER BY last_heartbeat_at DESC"
            );
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& r : rows) {
                arr.push_back({
                    {"worker_id", r[0].as<std::string>()},
                    {"hostname", r[1].as<std::string>()},
                    {"pid", r[2].as<int>()},
                    {"status", r[3].as<std::string>()},
                    {"last_heartbeat_at", r[4].as<std::string>()}
                });
            }
            std::cout << arr.dump(2) << "\n";
            return 0;
        }

        if (cmd == "tasks") {
            const std::string wf_id = get_opt(args, "--workflow-id", "");
            pqxx::read_transaction tx(db.raw());
            pqxx::result rows;
            if (wf_id.empty()) {
                rows = tx.exec(
                    "SELECT task_id::text, workflow_id::text, step_id, status, attempt, max_attempts, fencing_token, lease_owner "
                    "FROM workflow_tasks ORDER BY updated_at DESC LIMIT 100"
                );
            } else {
                rows = workflow::database::exec_query(tx, 
                    "SELECT task_id::text, workflow_id::text, step_id, status, attempt, max_attempts, fencing_token, lease_owner "
                    "FROM workflow_tasks WHERE workflow_id = $1::uuid ORDER BY created_at ASC",
                    pqxx::params{wf_id}
                );
            }
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& r : rows) {
                arr.push_back({
                    {"task_id", r[0].as<std::string>()},
                    {"workflow_id", r[1].as<std::string>()},
                    {"step_id", r[2].as<std::string>()},
                    {"status", r[3].as<std::string>()},
                    {"attempt", r[4].as<int>()},
                    {"max_attempts", r[5].as<int>()},
                    {"fencing_token", r[6].as<int64_t>()},
                    {"lease_owner", r[7].is_null() ? nlohmann::json(nullptr) : nlohmann::json(r[7].as<std::string>())}
                });
            }
            std::cout << arr.dump(2) << "\n";
            return 0;
        }

        if (cmd == "cancel") {
            const std::string id = get_opt(args, "--id");
            const std::string reason = get_opt(args, "--reason", "Cancelled via CLI");
            if (id.empty()) {
                throw std::invalid_argument("cancel requires --id UUID");
            }
            workflow::engine::WorkflowOrchestrator orch(db);
            const bool ok = orch.cancel_workflow(id, reason);
            std::cout << nlohmann::json({{"workflow_id", id}, {"cancelled", ok}}).dump(2) << "\n";
            return 0;
        }

        if (cmd == "recover") {
            workflow::recovery::RecoveryManager mgr(db);
            const auto stats = mgr.sweep_expired_leases();
            std::cout << nlohmann::json({
                {"scanned", stats.scanned},
                {"requeued", stats.requeued},
                {"dead_lettered", stats.dead_lettered}
            }).dump(2) << "\n";
            return 0;
        }

        if (cmd == "metrics") {
            workflow::metrics::MetricsCollector collector(db);
            std::cout << collector.collect().dump(2) << "\n";
            return 0;
        }

        print_usage();
        return 1;
    } catch (const std::exception& ex) {
        std::cerr << "workflow-cli error: " << ex.what() << "\n";
        return 1;
    }
}
