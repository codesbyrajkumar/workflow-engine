#pragma once

#include "workflow/database/connection.hpp"

#include <cstdint>

namespace workflow::recovery {

struct RecoveryStats {
    int64_t scanned{0};
    int64_t requeued{0};
    int64_t dead_lettered{0};
};

class RecoveryManager {
public:
    explicit RecoveryManager(database::DatabaseConnection& db);

    RecoveryStats sweep_expired_leases(int batch_limit = 50);

private:
    database::DatabaseConnection& db_;
};

}
