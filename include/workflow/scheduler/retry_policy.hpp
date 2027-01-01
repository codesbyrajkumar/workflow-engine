#pragma once

namespace workflow::scheduler {

int calculate_retry_backoff_ms(int initial_backoff_ms, int max_backoff_ms, int attempt);

}
