#include "workflow/core/config.hpp"

#include <cstdlib>
#include <stdexcept>

namespace workflow::core {

namespace {

std::string get_env_or_default(const char* name, const std::string& fallback) {
    const char* value = std::getenv(name);
    if (value == nullptr || value[0] == '\0') {
        return fallback;
    }
    return std::string(value);
}

int get_env_int_or_default(const char* name, int fallback) {
    const char* value = std::getenv(name);
    if (value == nullptr || value[0] == '\0') {
        return fallback;
    }
    return std::stoi(value);
}

}

EngineConfig load_config(const std::string& db_url_env) {
    EngineConfig config;
    config.db_url = get_env_or_default(db_url_env.c_str(), "");
    if (config.db_url.empty()) {
        throw std::runtime_error("Missing required database environment variable: " + db_url_env);
    }
    config.lease_seconds = get_env_int_or_default("WORKFLOW_LEASE_SECONDS", 10);
    config.heartbeat_ms = get_env_int_or_default("WORKFLOW_HEARTBEAT_MS", 2000);
    config.poll_ms = get_env_int_or_default("WORKFLOW_POLL_MS", 250);
    config.recovery_ms = get_env_int_or_default("WORKFLOW_RECOVERY_MS", 1000);
    config.api_host = get_env_or_default("WORKFLOW_API_HOST", "127.0.0.1");
    config.api_port = get_env_int_or_default("WORKFLOW_API_PORT", 8080);
    return config;
}

}