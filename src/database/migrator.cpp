#include "workflow/database/migrator.hpp"

#include <algorithm>
#include <fstream>
#include <sstream>
#include <stdexcept>

namespace workflow::database {

namespace {

std::string read_file_contents(const std::filesystem::path& path) {
    std::ifstream input(path);
    if (!input.is_open()) {
        throw std::runtime_error("Unable to open migration file: " + path.string());
    }
    std::ostringstream buffer;
    buffer << input.rdbuf();
    return buffer.str();
}

}

Migrator::Migrator(DatabaseConnection& db) : db_(db) {}

void Migrator::ensure_migrations_table() {
    pqxx::work tx(db_.raw());
    tx.exec(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        "version TEXT PRIMARY KEY, "
        "applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"
    );
    tx.commit();
}

bool Migrator::is_applied(const std::string& version) {
    pqxx::read_transaction tx(db_.raw());
    auto res = workflow::database::exec_query(tx, 
        "SELECT 1 FROM schema_migrations WHERE version = $1",
        pqxx::params{version}
    );
    return !res.empty();
}

MigrationSummary Migrator::apply_directory(const std::filesystem::path& migrations_dir) {
    if (!std::filesystem::exists(migrations_dir) || !std::filesystem::is_directory(migrations_dir)) {
        throw std::runtime_error("Migrations directory does not exist: " + migrations_dir.string());
    }

    ensure_migrations_table();

    std::vector<std::filesystem::path> files;
    for (const auto& entry : std::filesystem::directory_iterator(migrations_dir)) {
        if (entry.is_regular_file() && entry.path().extension() == ".sql") {
            files.push_back(entry.path());
        }
    }
    std::sort(files.begin(), files.end());

    MigrationSummary summary;
    for (const auto& file : files) {
        const std::string version = file.filename().string();
        if (is_applied(version)) {
            summary.skipped.push_back(version);
            continue;
        }

        const std::string sql = read_file_contents(file);
        pqxx::work tx(db_.raw());
        tx.exec(sql);
        workflow::database::exec_query(tx, 
            "INSERT INTO schema_migrations (version) VALUES ($1)",
            pqxx::params{version}
        );
        tx.commit();
        summary.applied.push_back(version);
    }

    return summary;
}

}
