#include "workflow/scheduler/retry_policy.hpp"

#include <algorithm>
#include <cstdint>

namespace workflow::scheduler {

int calculate_retry_backoff_ms(int initial_backoff_ms, int max_backoff_ms, int attempt) {
    if (initial_backoff_ms <= 0) {
        return 0;
    }
    const int bounded_attempt = std::max(attempt, 1);
    const int shift = std::min(bounded_attempt - 1, 16);
    const int64_t computed = static_cast<int64_t>(initial_backoff_ms) * (1LL << shift);
    return static_cast<int>(std::min<int64_t>(computed, max_backoff_ms));
}

}
