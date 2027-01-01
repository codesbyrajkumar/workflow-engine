#include "workflow/api/api_server.hpp"
#include "workflow/core/config.hpp"

#include <csignal>
#include <iostream>
#include <memory>
#include <string>

namespace {

workflow::api::ApiServer* g_server = nullptr;

void handle_signal(int) {
    if (g_server != nullptr) {
        g_server->stop();
    }
}

}

int main(int argc, char** argv) {
    try {
        const auto cfg = workflow::core::load_config("WORKFLOW_DB_URL");
        workflow::api::ServerOptions opts;
        opts.db_url = cfg.db_url;
        opts.host = cfg.api_host;
        opts.port = cfg.api_port;
        opts.recovery_ms = cfg.recovery_ms;
        opts.enable_recovery = true;
        opts.frontend_dir = WORKFLOW_FRONTEND_DIR;

        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i];
            if (arg == "--host" && i + 1 < argc) {
                opts.host = argv[++i];
            } else if (arg == "--port" && i + 1 < argc) {
                opts.port = std::stoi(argv[++i]);
            } else if (arg == "--db-url" && i + 1 < argc) {
                opts.db_url = argv[++i];
            } else if (arg == "--recovery-ms" && i + 1 < argc) {
                opts.recovery_ms = std::stoi(argv[++i]);
            } else if (arg == "--no-recovery") {
                opts.enable_recovery = false;
            }
        }

        workflow::api::ApiServer server(opts);
        g_server = &server;
        std::signal(SIGINT, handle_signal);
        std::signal(SIGTERM, handle_signal);

        std::cout << "Starting workflow-server on http://" << opts.host << ":" << opts.port
                  << " (recovery=" << (opts.enable_recovery ? "on" : "off") << ")" << std::endl;

        server.run_blocking();
        g_server = nullptr;
        std::cout << "Stopped workflow-server cleanly" << std::endl;
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "workflow-server error: " << ex.what() << "\n";
        return 1;
    }
}
