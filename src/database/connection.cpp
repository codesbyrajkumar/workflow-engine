#include "workflow/database/connection.hpp"

#include <stdexcept>

namespace workflow::database {

DatabaseConnection::DatabaseConnection(const std::string& connection_string)
    : conn_(std::make_unique<pqxx::connection>(connection_string)) {
    if (!conn_ || !conn_->is_open()) {
        throw std::runtime_error("Failed to open PostgreSQL connection");
    }
}

pqxx::connection& DatabaseConnection::raw() {
    if (!conn_ || !conn_->is_open()) {
        throw std::runtime_error("PostgreSQL connection is not open");
    }
    return *conn_;
}

bool DatabaseConnection::ping() {
    try {
        pqxx::read_transaction tx(raw());
        auto res = tx.exec("SELECT 1");
        return res.size() == 1 && res[0][0].as<int>() == 1;
    } catch (...) {
        return false;
    }
}

}