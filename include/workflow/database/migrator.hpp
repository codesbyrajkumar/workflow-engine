#pragma once

#include "workflow/database/connection.hpp"

#include <filesystem>
#include <string>
#include <vector>

namespace workflow::database {

struct MigrationSummary {
    std::vector<std::string> applied;
    std::vector<std::string> skipped;
};

class Migrator {
public:
    explicit Migrator(DatabaseConnection& db);
    MigrationSummary apply_directory(const std::filesystem::path& migrations_dir);

private:
    void ensure_migrations_table();
    bool is_applied(const std::string& version);

    DatabaseConnection& db_;
};

}