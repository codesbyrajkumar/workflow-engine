#include "workflow/core/config.hpp"
#include "workflow/core/uuid.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/database/migrator.hpp"
#include "workflow/engine/definition_registry.hpp"
#include "workflow/engine/orchestrator.hpp"
#include "workflow/replay/replay_engine.hpp"

#include <algorithm>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <nlohmann/json.hpp>
#include <string>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

struct BenchRow {
    int workflows{0};
    int workers{0};
    double wall_seconds{0.0};
    double wf_per_sec{0.0};
    double activities_per_sec{0.0};
    double p50_ms{0.0};
    double p95_ms{0.0};
    double p99_ms{0.0};
    double replay_ms_total{0.0};
    int replay_checked{0};
    int replay_consistent{0};
    int64_t duplicate_effects{0};
    double peak_rss_mb{0.0};
};

double percentile(std::vector<double> values, double p) {
    if (values.empty()) {
        return 0.0;
    }
    std::sort(values.begin(), values.end());
    const std::size_t idx = std::min<std::size_t>(
        values.size() - 1,
        static_cast<std::size_t>(p * static_cast<double>(values.size() - 1))
    );
    return values[idx];
}

void reset_benchmark_tables(workflow::database::DatabaseConnection& db) {
    pqxx::work tx(db.raw());
    tx.exec(
        "TRUNCATE TABLE "
        "dead_letter_tasks, invoices, payment_settlements, fund_reservations, "
        "side_effects, idempotency_records, activity_results, activity_attempts, "
        "workflow_tasks, workflow_events, workflow_instances, workers "
        "RESTART IDENTITY CASCADE"
    );
    tx.commit();
}

pid_t spawn_worker(const std::string& worker_bin, const std::string& worker_id, const std::string& db_url) {
    const pid_t pid = ::fork();
    if (pid == 0) {
        std::vector<std::string> args = {
            worker_bin,
            "--id", worker_id,
            "--db-url", db_url,
            "--lease-seconds", "10",
            "--heartbeat-ms", "2000",
            "--poll-ms", "10"
        };
        std::vector<char*> argv;
        argv.reserve(args.size() + 1);
        for (auto& s : args) {
            argv.push_back(s.data());
        }
        argv.push_back(nullptr);
        ::freopen("/dev/null", "w", stdout);
        ::freopen("/dev/null", "w", stderr);
        ::execv(worker_bin.c_str(), argv.data());
        ::_exit(127);
    }
    return pid;
}

BenchRow run_case(
    const std::string& db_url,
    const std::string& worker_bin,
    int num_workflows,
    int num_workers
) {
    workflow::database::DatabaseConnection db(db_url);
    reset_benchmark_tables(db);

    workflow::engine::WorkflowOrchestrator orch(db);
    std::vector<std::string> wf_ids;
    wf_ids.reserve(static_cast<std::size_t>(num_workflows));

    std::vector<pid_t> pids;
    for (int w = 0; w < num_workers; ++w) {
        pids.push_back(spawn_worker(worker_bin, "bench-w-" + std::to_string(w + 1), db_url));
    }

    const auto t_start = std::chrono::steady_clock::now();
    for (int i = 0; i < num_workflows; ++i) {
        const std::string ref = "B-" + std::to_string(num_workflows) + "-" +
                                std::to_string(num_workers) + "-" + std::to_string(i);
        wf_ids.push_back(orch.start_workflow(
            "payment_settlement",
            1,
            {{"transaction_ref", ref}, {"account_id", "ACC-BENCH"}, {"amount_paise", 100000}}
        ));
    }

    while (true) {
        pqxx::read_transaction tx(db.raw());
        const auto done = tx.exec(
            "SELECT COUNT(*) FROM workflow_instances WHERE status = 'COMPLETED'"
        )[0][0].as<int64_t>();
        if (done >= num_workflows) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    const auto t_end = std::chrono::steady_clock::now();

    for (pid_t pid : pids) {
        ::kill(pid, SIGTERM);
    }
    for (pid_t pid : pids) {
        int status = 0;
        ::waitpid(pid, &status, 0);
    }

    BenchRow row;
    row.workflows = num_workflows;
    row.workers = num_workers;
    row.wall_seconds = std::chrono::duration<double>(t_end - t_start).count();
    row.wf_per_sec = static_cast<double>(num_workflows) / row.wall_seconds;
    row.activities_per_sec = static_cast<double>(num_workflows * 4) / row.wall_seconds;

    std::vector<double> latencies;
    latencies.reserve(static_cast<std::size_t>(num_workflows));
    {
        pqxx::read_transaction tx(db.raw());
        auto lat_rows = tx.exec(
            "SELECT EXTRACT(EPOCH FROM (updated_at - created_at)) * 1000.0 "
            "FROM workflow_instances WHERE status = 'COMPLETED'"
        );
        for (const auto& r : lat_rows) {
            latencies.push_back(r[0].as<double>());
        }
        row.duplicate_effects = tx.exec(
            "SELECT "
            "(SELECT COUNT(*) FROM (SELECT idempotency_key FROM side_effects GROUP BY idempotency_key HAVING COUNT(*) > 1) a) + "
            "(SELECT COUNT(*) FROM (SELECT transaction_ref FROM payment_settlements GROUP BY transaction_ref HAVING COUNT(*) > 1) b)"
        )[0][0].as<int64_t>();
    }

    row.p50_ms = percentile(latencies, 0.50);
    row.p95_ms = percentile(latencies, 0.95);
    row.p99_ms = percentile(latencies, 0.99);

    const int replay_sample = std::min(num_workflows, 100);
    const auto r_start = std::chrono::steady_clock::now();
    for (int i = 0; i < replay_sample; ++i) {
        const auto rep = workflow::replay::ReplayEngine::replay_from_db(db, wf_ids[static_cast<std::size_t>(i)]);
        ++row.replay_checked;
        if (rep.matches_persisted_projection) {
            ++row.replay_consistent;
        }
    }
    const auto r_end = std::chrono::steady_clock::now();
    row.replay_ms_total = std::chrono::duration<double, std::milli>(r_end - r_start).count();

    struct rusage usage{};
    ::getrusage(RUSAGE_SELF, &usage);
    row.peak_rss_mb = static_cast<double>(usage.ru_maxrss) / 1024.0;

    return row;
}

}

int main() {
    try {
        const auto cfg = workflow::core::load_config("WORKFLOW_TEST_DB_URL");
        {
            workflow::database::DatabaseConnection db(cfg.db_url);
            workflow::database::Migrator migrator(db);
            migrator.apply_directory(WORKFLOW_MIGRATIONS_DIR);
            workflow::engine::DefinitionRegistry reg(db);
            const auto def = workflow::engine::load_definition_file(WORKFLOW_SAMPLE_DEF);
            reg.register_definition(def.raw_json);
        }

        const std::string worker_bin = WORKFLOW_WORKER_BIN;
        const std::vector<std::pair<int, int>> matrix = {
            {100, 1},
            {100, 2},
            {100, 4},
            {100, 8},
            {1000, 4}
        };

        std::vector<BenchRow> rows;
        std::cout << "workflows,workers,wall_s,wf_per_sec,act_per_sec,p50_ms,p95_ms,p99_ms,replay_ms,replay_ok,dup_effects,peak_rss_mb\n";

        for (const auto& [wf_count, w_count] : matrix) {
            const auto r = run_case(cfg.db_url, worker_bin, wf_count, w_count);
            rows.push_back(r);
            std::cout << r.workflows << "," << r.workers << ","
                      << std::fixed << std::setprecision(2)
                      << r.wall_seconds << "," << r.wf_per_sec << "," << r.activities_per_sec << ","
                      << r.p50_ms << "," << r.p95_ms << "," << r.p99_ms << ","
                      << r.replay_ms_total << "," << r.replay_consistent << "/" << r.replay_checked << ","
                      << r.duplicate_effects << "," << r.peak_rss_mb << "\n" << std::flush;
        }

        std::filesystem::create_directories("reports");
        std::ofstream csv("reports/benchmarks.csv");
        csv << "workflows,workers,wall_s,wf_per_sec,act_per_sec,p50_ms,p95_ms,p99_ms,replay_ms,replay_checked,replay_consistent,dup_effects,peak_rss_mb\n";
        nlohmann::json j = nlohmann::json::array();

        for (const auto& r : rows) {
            csv << r.workflows << "," << r.workers << ","
                << std::fixed << std::setprecision(2)
                << r.wall_seconds << "," << r.wf_per_sec << "," << r.activities_per_sec << ","
                << r.p50_ms << "," << r.p95_ms << "," << r.p99_ms << ","
                << r.replay_ms_total << "," << r.replay_checked << "," << r.replay_consistent << ","
                << r.duplicate_effects << "," << r.peak_rss_mb << "\n";
            j.push_back({
                {"workflows", r.workflows},
                {"workers", r.workers},
                {"wall_seconds", r.wall_seconds},
                {"workflows_per_sec", r.wf_per_sec},
                {"activities_per_sec", r.activities_per_sec},
                {"p50_ms", r.p50_ms},
                {"p95_ms", r.p95_ms},
                {"p99_ms", r.p99_ms},
                {"replay_ms_total", r.replay_ms_total},
                {"replay_checked", r.replay_checked},
                {"replay_consistent", r.replay_consistent},
                {"duplicate_effects", r.duplicate_effects},
                {"peak_rss_mb", r.peak_rss_mb}
            });
        }

        std::ofstream json_out("reports/benchmarks.json");
        json_out << j.dump(2) << "\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "workflow-bench failed: " << ex.what() << "\n";
        return 1;
    }
}
