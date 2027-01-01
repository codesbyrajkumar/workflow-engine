#pragma once

#include <string>
#include <string_view>

namespace workflow::core {

std::string sha256_hex(std::string_view input);

}
