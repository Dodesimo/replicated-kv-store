// URL helpers.
#pragma once
#include <cstdint>
#include <string>
#include <string_view>

namespace kv {

std::string urlDecode(std::string_view s);
std::string urlEncode(std::string_view s);
uint64_t parseNumber(const std::string& s);  // throws std::invalid_argument

}  // namespace kv
