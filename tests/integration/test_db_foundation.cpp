#include "workflow/core/config.hpp"
#include "workflow/database/connection.hpp"
#include "workflow/database/migrator.hpp"

#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("Assertion failed: " + message);
    }
}

}

int main() {
    try {
        const auto config = workflow::core::load_config("WORKFLOW_TEST_DB_URL");
        workflow::database::DatabaseConnection db(config.db_url);
        require(db.ping(), "Database ping must succeed");

        workflow::database::Migrator migrator(db);
        const auto first_run = migrator.apply_directory(WORKFLOW_MIGRATIONS_DIR);
        const auto second_run = migrator.apply_directory(WORKFLOW_MIGRATIONS_DIR);
        require(second_run.applied.empty(), "Second migration run must be idempotent");
        require(!second_run.skipped.empty(), "Second migration run must skip already applied migrations");

        pqxx::read_transaction tx(db.raw());
        auto rows = workflow::database::exec_query(tx, 
            "SELECT table_name FROM information_schema.tables WHERE table_schema = $1",
            pqxx::params{"public"}
        );

        std::set<std::string> tables;
        for (const auto& row : rows) {
            tables.insert(row[0].as<std::string>());
        }

        const std::vector<std::string> required_tables = {
            "schema_migrations",
            "workflow_definitions",
            "workflow_instances",
            "workflow_events",
            "workers",
            "workflow_tasks",
            "activity_attempts",
            "activity_results",
            "idempotency_records",
            "side_effects",
            "fund_reservations",
            "payment_settlements",
            "invoices",
            "dead_letter_tasks"
        };

        for (const auto& table : required_tables) {
            require(tables.count(table) == 1, "Missing required table: " + table);
        }

        std::cout << "db_foundation passed (applied=" << first_run.applied.size()
                  << ", verified_tables=" << required_tables.size() << ")\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "db_foundation failed: " << ex.what() << "\n";
        return 1;
    }
}
