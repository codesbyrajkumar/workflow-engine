#pragma once

#include <string>

namespace workflow::core {

class FailpointManager {
public:
    static void trigger(const std::string& point_name, const std::string& step_id = "");
};

}
