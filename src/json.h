// nlohmann/json, plus the few things we need around it.
#pragma once
#include <nlohmann/json.hpp>
#include <string>

namespace kv {

using Json = nlohmann::json;

// By default dump() throws on text that isn't UTF-8. We'd rather send a
// replacement character than take the node down.
inline std::string toText(const Json& j) { return j.dump(-1, ' ', false, Json::error_handler_t::replace); }

inline std::string quote(const std::string& s) { return toText(Json(s)); }

inline bool validUtf8(const std::string& s) {
  try {
    (void)Json(s).dump();
    return true;
  } catch (const Json::type_error&) {
    return false;
  }
}

}  // namespace kv
