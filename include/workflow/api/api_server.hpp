#pragma once

#include <atomic>
#include <filesystem>
#include <httplib.h>
#include <string>
#include <thread>

namespace workflow::api {

struct ServerOptions {
    std::string db_url;
    std::string host{"127.0.0.1"};
    int port{8080};
    int recovery_ms{1000};
    bool enable_recovery{true};
    std::filesystem::path frontend_dir;
};

class ApiServer {
public:
    explicit ApiServer(ServerOptions options);
    ~ApiServer();

    bool start_async();
    void run_blocking();
    void stop();
    int bound_port() const;

private:
    void register_routes();
    void start_recovery_loop();
    void stop_recovery_loop();

    ServerOptions options_;
    httplib::Server server_;
    std::atomic<bool> stop_flag_{false};
    std::jthread recovery_thread_;
    std::jthread server_thread_;
    int bound_port_{0};
};

}
