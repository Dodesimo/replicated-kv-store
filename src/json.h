// Just enough JSON for the client API.
#pragma once
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kv {

struct Json {
  enum Type { Null, Bool, Number, String, Array, Object } type = Null;
  bool boolean = false;
  double number = 0;
  std::string str;
  std::vector<Json> items;
  std::vector<std::pair<std::string, Json>> fields;

  const Json* find(std::string_view name) const {
    for (auto& [k, v] : fields)
      if (k == name) return &v;
    return nullptr;
  }
  static Json parse(std::string_view text);  // throws std::invalid_argument
};

std::string quote(std::string_view s);  // JSON string literal
bool validUtf8(std::string_view s);

}  // namespace kv
