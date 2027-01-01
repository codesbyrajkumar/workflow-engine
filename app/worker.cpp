#include "workflow/core/config.hpp"
#include "workflow/worker/worker_node.hpp"

#include <atomic>
#include <csignal>
#include <iostream>
#include <string>

namespace {

std::atomic<bool> g_stop_requested{false};

void handle_signal(int) {
    g_stop_requested.store(true);
}

}

int main(int argc, char** argv) {
    try {
        const auto cfg = workflow::core::load_config("WORKFLOW_DB_URL");
        workflow::worker::WorkerOptions opts;
        opts.worker_id = "worker-1";
        opts.db_url = cfg.db_url;
        opts.lease_seconds = cfg.lease_seconds;
        opts.heartbeat_ms = cfg.heartbeat_ms;
        opts.poll_ms = cfg.poll_ms;
        opts.recovery_ms = cfg.recovery_ms;

        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i];
            if (arg == "--id" && i + 1 < argc) {
                opts.worker_id = argv[++i];
            } else if (arg == "--db-url" && i + 1 < argc) {
                opts.db_url = argv[++i];
            } else if (arg == "--lease-seconds" && i + 1 < argc) {
                opts.lease_seconds = std::stoi(argv[++i]);
            } else if (arg == "--heartbeat-ms" && i + 1 < argc) {
                opts.heartbeat_ms = std::stoi(argv[++i]);
            } else if (arg == "--poll-ms" && i + 1 < argc) {
                opts.poll_ms = std::stoi(argv[++i]);
            } else if (arg == "--recovery-ms" && i + 1 < argc) {
                opts.recovery_ms = std::stoi(argv[++i]);
            } else if (arg == "--enable-recovery") {
                opts.enable_recovery = true;
            } else if (arg == "--max-tasks" && i + 1 < argc) {
                opts.max_tasks = std::stoi(argv[++i]);
            }
        }

        std::signal(SIGINT, handle_signal);
        std::signal(SIGTERM, handle_signal);

        std::cout << "Starting workflow-worker id=" << opts.worker_id
                  << " lease_s=" << opts.lease_seconds
                  << " heartbeat_ms=" << opts.heartbeat_ms
                  << " recovery=" << (opts.enable_recovery ? "on" : "off")
                  << std::endl;

        workflow::worker::WorkerNode node(std::move(opts));
        node.run(g_stop_requested);

        std::cout << "Stopped workflow-worker cleanly" << std::endl;
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "workflow-worker error: " << ex.what() << "\n";
        return 1;
    }
}
