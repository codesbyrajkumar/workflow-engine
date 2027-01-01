#include "workflow/api/api_server.hpp"

#include "workflow/core/types.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/orchestrator.hpp"
#include "workflow/events/event_store.hpp"
#include "workflow/metrics/metrics_collector.hpp"
#include "workflow/recovery/recovery_manager.hpp"
#include "workflow/replay/replay_engine.hpp"

#include <chrono>
#include <nlohmann/json.hpp>
#include <stdexcept>

namespace workflow::api {

namespace {

void send_json(httplib::Response& res, int status, const nlohmann::json& body) {
    res.status = status;
    res.set_content(body.dump(), "application/json");
}

void send_error(httplib::Response& res, int status, const std::string& message) {
    send_json(res, status, {{"error", message}});
}

nlohmann::json summary_to_json(const engine::WorkflowInstanceSummary& s) {
    return {
        {"workflow_id", s.workflow_id},
        {"definition_name", s.definition_name},
        {"definition_version", s.definition_version},
        {"status", core::to_string(s.status)},
        {"input", s.input_json},
        {"result", s.result_json.has_value() ? *s.result_json : nlohmann::json(nullptr)},
        {"last_error", s.last_error.has_value() ? nlohmann::json(*s.last_error) : nlohmann::json(nullptr)},
        {"last_event_seq", s.last_event_seq},
        {"state_digest", s.state_digest},
        {"created_at", s.created_at},
        {"updated_at", s.updated_at}
    };
}

}

ApiServer::ApiServer(ServerOptions options) : options_(std::move(options)) {
    server_.set_payload_max_length(1024 * 1024);
    register_routes();
}

ApiServer::~ApiServer() {
    stop();
}

void ApiServer::register_routes() {
    if (!options_.frontend_dir.empty() && std::filesystem::exists(options_.frontend_dir)) {
        server_.set_mount_point("/", options_.frontend_dir.string());
    }

    server_.Get("/health", [](const httplib::Request&, httplib::Response& res) {
        send_json(res, 200, {{"status", "ok"}});
    });

    server_.Get("/ready", [this](const httplib::Request&, httplib::Response& res) {
        try {
            database::DatabaseConnection db(options_.db_url);
            if (!db.ping()) {
                send_error(res, 503, "Database ping failed");
                return;
            }
            send_json(res, 200, {{"status", "ready"}});
        } catch (const std::exception& ex) {
            send_error(res, 503, ex.what());
        }
    });

    server_.Get("/metrics", [this](const httplib::Request&, httplib::Response& res) {
        try {
            database::DatabaseConnection db(options_.db_url);
            metrics::MetricsCollector collector(db);
            send_json(res, 200, collector.collect());
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });

    server_.Post("/definitions", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const auto body = nlohmann::json::parse(req.body);
            database::DatabaseConnection db(options_.db_url);
            engine::DefinitionRegistry reg(db);
            const auto def = reg.register_definition(body);
            send_json(res, 201, {
                {"name", def.name},
                {"version", def.version},
                {"definition_hash", def.definition_hash},
                {"step_count", def.steps.size()}
            });
        } catch (const nlohmann::json::exception& ex) {
            send_error(res, 400, std::string("Invalid JSON: ") + ex.what());
        } catch (const std::invalid_argument& ex) {
            send_error(res, 400, ex.what());
        } catch (const std::exception& ex) {
            send_error(res, 409, ex.what());
        }
    });

    server_.Get("/definitions", [this](const httplib::Request&, httplib::Response& res) {
        try {
            database::DatabaseConnection db(options_.db_url);
            engine::DefinitionRegistry reg(db);
            const auto defs = reg.list_definitions();
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& d : defs) {
                arr.push_back({
                    {"name", d.name},
                    {"version", d.version},
                    {"definition_hash", d.definition_hash},
                    {"definition", d.raw_json}
                });
            }
            send_json(res, 200, {{"definitions", arr}});
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });

    server_.Get(R"(/definitions/([A-Za-z0-9_\-]+)$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string name = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            pqxx::read_transaction tx(db.raw());
            auto rows = workflow::database::exec_query(tx, 
                "SELECT name, version, definition_hash, definition_json::text, created_at::text "
                "FROM workflow_definitions WHERE name = $1 ORDER BY version DESC",
                pqxx::params{name}
            );
            if (rows.empty()) {
                send_error(res, 404, "Workflow definition not found");
                return;
            }
            nlohmann::json versions = nlohmann::json::array();
            for (const auto& r : rows) {
                versions.push_back({
                    {"name", r[0].as<std::string>()},
                    {"version", r[1].as<int>()},
                    {"definition_hash", r[2].as<std::string>()},
                    {"definition", nlohmann::json::parse(r[3].as<std::string>())},
                    {"created_at", r[4].as<std::string>()}
                });
            }
            send_json(res, 200, {{"versions", versions}});
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });

    server_.Post("/workflows", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const auto body = nlohmann::json::parse(req.body);
            if (!body.contains("definition_name") || !body["definition_name"].is_string()) {
                send_error(res, 400, "Missing string field 'definition_name'");
                return;
            }
            const std::string def_name = body["definition_name"].get<std::string>();
            const int def_version = body.value("definition_version", 1);
            const nlohmann::json input = body.value("input", nlohmann::json::object());

            database::DatabaseConnection db(options_.db_url);
            engine::WorkflowOrchestrator orch(db);
            const std::string wf_id = orch.start_workflow(def_name, def_version, input);
            const auto summary = orch.get_workflow(wf_id);
            send_json(res, 201, summary_to_json(summary));
        } catch (const nlohmann::json::exception& ex) {
            send_error(res, 400, std::string("Invalid JSON: ") + ex.what());
        } catch (const std::invalid_argument& ex) {
            send_error(res, 400, ex.what());
        } catch (const std::exception& ex) {
            send_error(res, 404, ex.what());
        }
    });

    server_.Get("/workflows", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            int limit = 100;
            if (req.has_param("limit")) {
                limit = std::clamp(std::stoi(req.get_param_value("limit")), 1, 500);
            }
            database::DatabaseConnection db(options_.db_url);
            engine::WorkflowOrchestrator orch(db);
            const auto list = orch.list_workflows(limit);
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& s : list) {
                arr.push_back(summary_to_json(s));
            }
            send_json(res, 200, {{"workflows", arr}});
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });

    server_.Get(R"(/workflows/([0-9a-fA-F\-]+)/history$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string wf_id = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            events::EventStore store(db);
            const auto events = store.read_events(wf_id);
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& ev : events) {
                arr.push_back({
                    {"event_id", ev.event_id},
                    {"seq_no", ev.seq_no},
                    {"event_type", core::to_string(ev.event_type)},
                    {"definition_version", ev.definition_version},
                    {"step_id", ev.step_id.has_value() ? nlohmann::json(*ev.step_id) : nlohmann::json(nullptr)},
                    {"attempt", ev.attempt.has_value() ? nlohmann::json(*ev.attempt) : nlohmann::json(nullptr)},
                    {"payload", ev.payload},
                    {"recorded_at", ev.recorded_at}
                });
            }
            send_json(res, 200, {{"workflow_id", wf_id}, {"events", arr}});
        } catch (const std::exception& ex) {
            send_error(res, 400, ex.what());
        }
    });

    server_.Get(R"(/workflows/([0-9a-fA-F\-]+)/tasks$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string wf_id = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            pqxx::read_transaction tx(db.raw());
            auto rows = workflow::database::exec_query(tx, 
                "SELECT task_id::text, step_id, activity_type, status, attempt, max_attempts, "
                "fencing_token, lease_owner, lease_expires_at::text, last_error, updated_at::text "
                "FROM workflow_tasks WHERE workflow_id = $1::uuid ORDER BY created_at ASC",
                pqxx::params{wf_id}
            );
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& r : rows) {
                arr.push_back({
                    {"task_id", r[0].as<std::string>()},
                    {"step_id", r[1].as<std::string>()},
                    {"activity_type", r[2].as<std::string>()},
                    {"status", r[3].as<std::string>()},
                    {"attempt", r[4].as<int>()},
                    {"max_attempts", r[5].as<int>()},
                    {"fencing_token", r[6].as<int64_t>()},
                    {"lease_owner", r[7].is_null() ? nlohmann::json(nullptr) : nlohmann::json(r[7].as<std::string>())},
                    {"lease_expires_at", r[8].is_null() ? nlohmann::json(nullptr) : nlohmann::json(r[8].as<std::string>())},
                    {"last_error", r[9].is_null() ? nlohmann::json(nullptr) : nlohmann::json(r[9].as<std::string>())},
                    {"updated_at", r[10].as<std::string>()}
                });
            }
            send_json(res, 200, {{"workflow_id", wf_id}, {"tasks", arr}});
        } catch (const std::exception& ex) {
            send_error(res, 400, ex.what());
        }
    });

    server_.Get(R"(/workflows/([0-9a-fA-F\-]+)/result$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string wf_id = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            engine::WorkflowOrchestrator orch(db);
            const auto summary = orch.get_workflow(wf_id);
            send_json(res, 200, {
                {"workflow_id", summary.workflow_id},
                {"status", core::to_string(summary.status)},
                {"result", summary.result_json.has_value() ? *summary.result_json : nlohmann::json(nullptr)},
                {"last_error", summary.last_error.has_value() ? nlohmann::json(*summary.last_error) : nlohmann::json(nullptr)}
            });
        } catch (const std::exception& ex) {
            send_error(res, 404, ex.what());
        }
    });

    server_.Post(R"(/workflows/([0-9a-fA-F\-]+)/replay$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string wf_id = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            const auto replay = replay::ReplayEngine::replay_from_db(db, wf_id);
            send_json(res, 200, {
                {"workflow_id", wf_id},
                {"status", core::to_string(replay.state.status)},
                {"last_event_seq", replay.state.last_event_seq},
                {"completed_steps", replay.state.completed_steps},
                {"state_digest", replay.state_digest},
                {"matches_persisted_projection", replay.matches_persisted_projection},
                {"divergence_reason", replay.divergence_reason}
            });
        } catch (const std::exception& ex) {
            send_error(res, 400, ex.what());
        }
    });

    server_.Post(R"(/workflows/([0-9a-fA-F\-]+)/cancel$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string wf_id = req.matches[1];
            std::string reason = "Cancelled via API";
            if (!req.body.empty()) {
                const auto body = nlohmann::json::parse(req.body);
                reason = body.value("reason", reason);
            }
            database::DatabaseConnection db(options_.db_url);
            engine::WorkflowOrchestrator orch(db);
            const bool cancelled = orch.cancel_workflow(wf_id, reason);
            send_json(res, 200, {{"workflow_id", wf_id}, {"cancelled", cancelled}});
        } catch (const std::exception& ex) {
            send_error(res, 400, ex.what());
        }
    });

    server_.Get(R"(/workflows/([0-9a-fA-F\-]+)$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string wf_id = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            engine::WorkflowOrchestrator orch(db);
            send_json(res, 200, summary_to_json(orch.get_workflow(wf_id)));
        } catch (const std::exception& ex) {
            send_error(res, 404, ex.what());
        }
    });

    server_.Get("/workers", [this](const httplib::Request&, httplib::Response& res) {
        try {
            database::DatabaseConnection db(options_.db_url);
            pqxx::read_transaction tx(db.raw());
            auto rows = tx.exec(
                "SELECT worker_id, hostname, pid, status, last_heartbeat_at::text, started_at::text "
                "FROM workers ORDER BY last_heartbeat_at DESC"
            );
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& r : rows) {
                arr.push_back({
                    {"worker_id", r[0].as<std::string>()},
                    {"hostname", r[1].as<std::string>()},
                    {"pid", r[2].as<int>()},
                    {"status", r[3].as<std::string>()},
                    {"last_heartbeat_at", r[4].as<std::string>()},
                    {"started_at", r[5].as<std::string>()}
                });
            }
            send_json(res, 200, {{"workers", arr}});
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });

    server_.Get(R"(/workers/([A-Za-z0-9_\-]+)$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string worker_id = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            pqxx::read_transaction tx(db.raw());
            auto rows = workflow::database::exec_query(tx, 
                "SELECT worker_id, hostname, pid, status, last_heartbeat_at::text, started_at::text "
                "FROM workers WHERE worker_id = $1",
                pqxx::params{worker_id}
            );
            if (rows.empty()) {
                send_error(res, 404, "Worker not found");
                return;
            }
            const auto& r = rows[0];
            send_json(res, 200, {
                {"worker_id", r[0].as<std::string>()},
                {"hostname", r[1].as<std::string>()},
                {"pid", r[2].as<int>()},
                {"status", r[3].as<std::string>()},
                {"last_heartbeat_at", r[4].as<std::string>()},
                {"started_at", r[5].as<std::string>()}
            });
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });

    server_.Get("/tasks", [this](const httplib::Request&, httplib::Response& res) {
        try {
            database::DatabaseConnection db(options_.db_url);
            pqxx::read_transaction tx(db.raw());
            auto rows = tx.exec(
                "SELECT task_id::text, workflow_id::text, step_id, activity_type, status, "
                "attempt, max_attempts, fencing_token, lease_owner, updated_at::text "
                "FROM workflow_tasks ORDER BY updated_at DESC LIMIT 200"
            );
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& r : rows) {
                arr.push_back({
                    {"task_id", r[0].as<std::string>()},
                    {"workflow_id", r[1].as<std::string>()},
                    {"step_id", r[2].as<std::string>()},
                    {"activity_type", r[3].as<std::string>()},
                    {"status", r[4].as<std::string>()},
                    {"attempt", r[5].as<int>()},
                    {"max_attempts", r[6].as<int>()},
                    {"fencing_token", r[7].as<int64_t>()},
                    {"lease_owner", r[8].is_null() ? nlohmann::json(nullptr) : nlohmann::json(r[8].as<std::string>())},
                    {"updated_at", r[9].as<std::string>()}
                });
            }
            send_json(res, 200, {{"tasks", arr}});
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });

    server_.Get(R"(/tasks/([0-9a-fA-F\-]+)$)", [this](const httplib::Request& req, httplib::Response& res) {
        try {
            const std::string task_id = req.matches[1];
            database::DatabaseConnection db(options_.db_url);
            pqxx::read_transaction tx(db.raw());
            auto rows = workflow::database::exec_query(tx, 
                "SELECT task_id::text, workflow_id::text, step_id, activity_type, status, "
                "attempt, max_attempts, fencing_token, lease_owner, last_error, updated_at::text "
                "FROM workflow_tasks WHERE task_id = $1::uuid",
                pqxx::params{task_id}
            );
            if (rows.empty()) {
                send_error(res, 404, "Task not found");
                return;
            }
            const auto& r = rows[0];
            send_json(res, 200, {
                {"task_id", r[0].as<std::string>()},
                {"workflow_id", r[1].as<std::string>()},
                {"step_id", r[2].as<std::string>()},
                {"activity_type", r[3].as<std::string>()},
                {"status", r[4].as<std::string>()},
                {"attempt", r[5].as<int>()},
                {"max_attempts", r[6].as<int>()},
                {"fencing_token", r[7].as<int64_t>()},
                {"lease_owner", r[8].is_null() ? nlohmann::json(nullptr) : nlohmann::json(r[8].as<std::string>())},
                {"last_error", r[9].is_null() ? nlohmann::json(nullptr) : nlohmann::json(r[9].as<std::string>())},
                {"updated_at", r[10].as<std::string>()}
            });
        } catch (const std::exception& ex) {
            send_error(res, 400, ex.what());
        }
    });

    server_.Get("/dead-letter", [this](const httplib::Request&, httplib::Response& res) {
        try {
            database::DatabaseConnection db(options_.db_url);
            pqxx::read_transaction tx(db.raw());
            auto rows = tx.exec(
                "SELECT dlq_id, task_id::text, workflow_id::text, step_id, activity_type, "
                "attempts, last_error, dead_lettered_at::text "
                "FROM dead_letter_tasks ORDER BY dead_lettered_at DESC LIMIT 200"
            );
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& r : rows) {
                arr.push_back({
                    {"dlq_id", r[0].as<int64_t>()},
                    {"task_id", r[1].as<std::string>()},
                    {"workflow_id", r[2].as<std::string>()},
                    {"step_id", r[3].as<std::string>()},
                    {"activity_type", r[4].as<std::string>()},
                    {"attempts", r[5].as<int>()},
                    {"last_error", r[6].as<std::string>()},
                    {"dead_lettered_at", r[7].as<std::string>()}
                });
            }
            send_json(res, 200, {{"dead_letter_tasks", arr}});
        } catch (const std::exception& ex) {
            send_error(res, 500, ex.what());
        }
    });
}

void ApiServer::start_recovery_loop() {
    if (!options_.enable_recovery) {
        return;
    }
    recovery_thread_ = std::jthread([this](std::stop_token stoken) {
        while (!stoken.stop_requested() && !stop_flag_.load()) {
            try {
                database::DatabaseConnection rec_db(options_.db_url);
                recovery::RecoveryManager manager(rec_db);
                manager.sweep_expired_leases();
            } catch (...) {
            }
            for (int elapsed = 0; elapsed < options_.recovery_ms && !stoken.stop_requested() && !stop_flag_.load(); elapsed += 50) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
    });
}

void ApiServer::stop_recovery_loop() {
    if (recovery_thread_.joinable()) {
        recovery_thread_.request_stop();
        recovery_thread_.join();
    }
}

bool ApiServer::start_async() {
    stop_flag_.store(false);
    if (options_.port == 0) {
        bound_port_ = server_.bind_to_any_port(options_.host);
        if (bound_port_ <= 0) {
            return false;
        }
    } else {
        if (!server_.bind_to_port(options_.host, options_.port)) {
            return false;
        }
        bound_port_ = options_.port;
    }

    start_recovery_loop();
    server_thread_ = std::jthread([this] {
        server_.listen_after_bind();
    });

    for (int i = 0; i < 40; ++i) {
        if (server_.is_running()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    return server_.is_running();
}

void ApiServer::run_blocking() {
    stop_flag_.store(false);
    start_recovery_loop();
    bound_port_ = options_.port;
    server_.listen(options_.host, options_.port);
    stop_recovery_loop();
}

void ApiServer::stop() {
    stop_flag_.store(true);
    if (server_.is_running()) {
        server_.stop();
    }
    if (server_thread_.joinable()) {
        server_thread_.join();
    }
    stop_recovery_loop();
}

int ApiServer::bound_port() const {
    return bound_port_;
}

}
