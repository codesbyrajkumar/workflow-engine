#pragma once

#include "workflow/activities/activity_registry.hpp"
#include "workflow/core/config.hpp"
#include "workflow/scheduler/task_queue.hpp"

#include <atomic>
#include <cstdint>
#include <string>

namespace workflow::worker {

enum class CommitStatus {
    COMMITTED,
    ALREADY_COMMITTED,
    STALE_FENCING_REJECTED,
    WORKFLOW_NOT_RUNNING
};

struct WorkerOptions {
    std::string worker_id;
    std::string db_url;
    int lease_seconds{10};
    int heartbeat_ms{2000};
    int poll_ms{250};
    int recovery_ms{1000};
    bool enable_recovery{false};
    int max_tasks{0};
};

class WorkerNode {
public:
    explicit WorkerNode(WorkerOptions options);

    void run(std::atomic<bool>& stop_flag);
    bool process_one_task();

    CommitStatus commit_activity_success(
        database::DatabaseConnection& db,
        const scheduler::ClaimedTask& task,
        const activities::ActivityContext& ctx,
        const activities::ActivityOutcome& outcome
    );

    void record_activity_failure(
        database::DatabaseConnection& db,
        const scheduler::ClaimedTask& task,
        const std::string& error_message,
        bool retryable
    );

private:
    WorkerOptions options_;
    activities::ActivityRegistry registry_;
};

}
