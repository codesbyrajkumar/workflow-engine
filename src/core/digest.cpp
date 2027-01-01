#include "workflow/core/digest.hpp"

#include <cstdint>
#include <iomanip>
#include <sstream>

namespace workflow::core {

namespace {

uint64_t fmix64(uint64_t k) {
    k ^= k >> 33U;
    k *= 0xff51afd7ed558ccdULL;
    k ^= k >> 33U;
    k *= 0xc4ceb9fe1a85ec53ULL;
    k ^= k >> 33U;
    return k;
}

}

std::string deterministic_digest_hex(std::string_view input) {
    uint64_t h1 = 14695981039346656037ULL;
    uint64_t h2 = 1099511628211ULL ^ 0x9e3779b97f4a7c15ULL;

    for (std::size_t i = 0; i < input.size(); ++i) {
        const auto byte = static_cast<uint64_t>(static_cast<unsigned char>(input[i]));
        h1 ^= byte;
        h1 *= 1099511628211ULL;
        h2 ^= byte + (static_cast<uint64_t>(i) * 0x9e3779b97f4a7c15ULL);
        h2 *= 1099511628211ULL;
    }

    h1 ^= static_cast<uint64_t>(input.size());
    h2 ^= static_cast<uint64_t>(input.size()) << 1U;
    h1 = fmix64(h1 ^ h2);
    h2 = fmix64(h2 ^ h1);

    std::ostringstream oss;
    oss << std::hex << std::setfill('0')
        << std::setw(16) << h1
        << std::setw(16) << h2;
    return oss.str();
}

}
