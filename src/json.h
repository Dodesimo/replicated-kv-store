// JSON strings.
#pragma once
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kv {

std::string quote(std::string_view s);  // JSON string literal
bool validUtf8(std::string_view s);

}  // namespace kv
