#pragma once

#include "workflow/database/query.hpp"

#include <memory>
#include <pqxx/pqxx>
#include <string>

namespace workflow::database {

class DatabaseConnection {
public:
    explicit DatabaseConnection(const std::string& connection_string);
    ~DatabaseConnection() = default;

    DatabaseConnection(const DatabaseConnection&) = delete;
    DatabaseConnection& operator=(const DatabaseConnection&) = delete;

    DatabaseConnection(DatabaseConnection&&) noexcept = default;
    DatabaseConnection& operator=(DatabaseConnection&&) noexcept = default;

    pqxx::connection& raw();
    bool ping();

private:
    std::unique_ptr<pqxx::connection> conn_;
};

}
