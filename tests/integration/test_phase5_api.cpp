#include "workflow/api/api_server.hpp"
#include "workflow/core/config.hpp"
#include "workflow/core/uuid.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/database/migrator.hpp"
#include "workflow/worker/worker_node.hpp"

#include <fstream>
#include <httplib.h>
#include <iostream>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("Phase 5 API assertion failed: " + message);
    }
}

}

int main() {
    try {
        const auto cfg = workflow::core::load_config("WORKFLOW_TEST_DB_URL");
        {
            workflow::database::DatabaseConnection db(cfg.db_url);
            workflow::database::Migrator migrator(db);
            migrator.apply_directory(WORKFLOW_MIGRATIONS_DIR);
        }

        workflow::api::ServerOptions opts;
        opts.db_url = cfg.db_url;
        opts.host = "127.0.0.1";
        opts.port = 0;
        opts.enable_recovery = false;
        opts.frontend_dir = WORKFLOW_FRONTEND_DIR;

        workflow::api::ApiServer server(opts);
        require(server.start_async(), "ApiServer must start on ephemeral localhost port");

        httplib::Client client("127.0.0.1", server.bound_port());
        client.set_connection_timeout(5, 0);
        client.set_read_timeout(10, 0);

        auto health = client.Get("/health");
        require(health && health->status == 200, "GET /health must return 200");

        auto ready = client.Get("/ready");
        require(ready && ready->status == 200, "GET /ready must return 200");

        std::ifstream def_file(WORKFLOW_SAMPLE_DEF);
        nlohmann::json def_json;
        def_file >> def_json;
        auto reg_res = client.Post("/definitions", def_json.dump(), "application/json");
        require(reg_res && reg_res->status == 201, "POST /definitions must return 201");

        const std::string tx_ref = "API-" + workflow::core::generate_uuid_v4().substr(0, 10);
        const nlohmann::json start_req = {
            {"definition_name", "payment_settlement"},
            {"definition_version", 1},
            {"input", {
                {"transaction_ref", tx_ref},
                {"account_id", "ACC-API-1"},
                {"amount_paise", 420000}
            }}
        };
        auto start_res = client.Post("/workflows", start_req.dump(), "application/json");
        require(start_res && start_res->status == 201, "POST /workflows must return 201");
        const auto started = nlohmann::json::parse(start_res->body);
        const std::string wf_id = started["workflow_id"].get<std::string>();

        workflow::worker::WorkerOptions wopts;
        wopts.worker_id = "api-test-worker";
        wopts.db_url = cfg.db_url;
        workflow::worker::WorkerNode worker(wopts);
        while (worker.process_one_task()) {
        }

        auto get_wf = client.Get("/workflows/" + wf_id);
        require(get_wf && get_wf->status == 200, "GET /workflows/{id} must return 200");
        const auto wf_body = nlohmann::json::parse(get_wf->body);
        require(wf_body["status"].get<std::string>() == "COMPLETED", "Workflow must be COMPLETED");

        auto replay_res = client.Post("/workflows/" + wf_id + "/replay", "", "application/json");
        require(replay_res && replay_res->status == 200, "POST /workflows/{id}/replay must return 200");
        const auto replay_body = nlohmann::json::parse(replay_res->body);
        require(replay_body["matches_persisted_projection"].get<bool>(), "Replay must match persisted projection");

        auto metrics_res = client.Get("/metrics");
        require(metrics_res && metrics_res->status == 200, "GET /metrics must return 200");
        const auto metrics_body = nlohmann::json::parse(metrics_res->body);
        require(
            metrics_body["reliability"]["duplicate_committed_effects"].get<int64_t>() == 0,
            "Duplicate committed effects must be 0"
        );

        auto index_res = client.Get("/");
        require(index_res && index_res->status == 200, "GET / must serve monitoring dashboard");

        server.stop();
        std::cout << "phase5_api passed (wf_id=" << wf_id
                  << ", port=" << server.bound_port() << ")\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "phase5_api failed: " << ex.what() << "\n";
        return 1;
    }
}
