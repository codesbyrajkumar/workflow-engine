#include "workflow/core/failpoint.hpp"

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <thread>
#include <unistd.h>

namespace workflow::core {

void FailpointManager::trigger(const std::string& point_name, const std::string& step_id) {
    const char* target = std::getenv("WORKFLOW_FAILPOINT_NAME");
    if (target == nullptr || target[0] == '\0' || point_name != target) {
        return;
    }

    const char* step_filter = std::getenv("WORKFLOW_FAILPOINT_STEP");
    if (step_filter != nullptr && step_filter[0] != '\0' && step_id != step_filter) {
        return;
    }

    const char* ready_file = std::getenv("WORKFLOW_FAILPOINT_READY_FILE");
    if (ready_file != nullptr && ready_file[0] != '\0') {
        const std::string tmp_path = std::string(ready_file) + ".tmp";
        {
            std::ofstream out(tmp_path, std::ios::trunc);
            out << ::getpid() << " " << point_name << " " << step_id << "\n";
            out.flush();
        }
        ::rename(tmp_path.c_str(), ready_file);
    }

    const char* mode = std::getenv("WORKFLOW_FAILPOINT_MODE");
    const std::string mode_str = (mode != nullptr && mode[0] != '\0') ? std::string(mode) : "wait";

    int wait_ms = 60000;
    const char* wait_env = std::getenv("WORKFLOW_FAILPOINT_WAIT_MS");
    if (wait_env != nullptr && wait_env[0] != '\0') {
        wait_ms = std::stoi(wait_env);
    }

    if (mode_str == "kill") {
        ::kill(::getpid(), SIGKILL);
    } else if (mode_str == "wait") {
        for (int elapsed = 0; elapsed < wait_ms; elapsed += 50) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
}

}
