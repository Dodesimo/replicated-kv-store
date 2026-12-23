#include "http.h"

#include <charconv>
#include <cstring>
#include <stdexcept>

namespace kv {
uint64_t parseNumber(const std::string& s) {
  uint64_t v = 0;
  auto [end, err] = std::from_chars(s.data(), s.data() + s.size(), v);
  if (err != std::errc() || end != s.data() + s.size() || s.empty())
    throw std::invalid_argument("not a number: '" + s + "'");
  return v;
}

std::string urlDecode(std::string_view s) {
  std::string out;
  for (size_t i = 0; i < s.size(); i++) {
    if (s[i] != '%') {
      out += s[i];
      continue;
    }
    unsigned v = 0;
    if (i + 2 >= s.size() || std::from_chars(&s[i + 1], &s[i + 1] + 2, v, 16).ptr != &s[i + 1] + 2)
      throw std::invalid_argument("bad percent-encoding");
    out += char(v);
    i += 2;
  }
  return out;
}

std::string urlEncode(std::string_view s) {
  static const char* hex = "0123456789ABCDEF";
  std::string out;
  for (unsigned char c : s) {
    if (std::isalnum(c) || (c && std::strchr("-_.~", c))) out += char(c);
    else ((out += '%') += hex[c >> 4]) += hex[c & 15];
  }
  return out;
}

}  // namespace kv
