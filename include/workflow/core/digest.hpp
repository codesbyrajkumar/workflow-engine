#pragma once

#include <string>
#include <string_view>

namespace workflow::core {

std::string deterministic_digest_hex(std::string_view input);

}
