#pragma once

#include "workflow/database/connection.hpp"

#include <nlohmann/json.hpp>

namespace workflow::metrics {

class MetricsCollector {
public:
    explicit MetricsCollector(database::DatabaseConnection& db);
    nlohmann::json collect();

private:
    database::DatabaseConnection& db_;
};

}
