#pragma once

#include <cstdint>
#include <string>

namespace workflow::core {

struct EngineConfig {
    std::string db_url;
    int lease_seconds{10};
    int heartbeat_ms{2000};
    int poll_ms{250};
    int recovery_ms{1000};
    std::string api_host{"127.0.0.1"};
    int api_port{8080};
};

EngineConfig load_config(const std::string& db_url_env = "WORKFLOW_DB_URL");

}