#include "json.h"

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>

namespace kv {
namespace {

struct Parser {
  std::string_view s;
  size_t p = 0;

  [[noreturn]] void bad(const char* why) {
    throw std::invalid_argument(std::string("invalid JSON: ") + why + " at byte " + std::to_string(p));
  }
  void ws() {
    while (p < s.size() && (s[p] == ' ' || s[p] == '\t' || s[p] == '\n' || s[p] == '\r')) p++;
  }
  // Takes the next character if it's the one we want.
  bool eat(char c) {
    ws();
    if (p < s.size() && s[p] == c) return p++, true;
    return false;
  }
  void need(char c) {
    if (!eat(c)) bad("unexpected character");
  }
  bool word(std::string_view w) {
    if (s.substr(p, w.size()) != w) return false;
    p += w.size();
    return true;
  }
  unsigned hex4() {
    unsigned v = 0;
    for (int i = 0; i < 4; i++, p++) {
      char c = p < s.size() ? s[p] : 0;
      if (c >= '0' && c <= '9') v = v * 16 + unsigned(c - '0');
      else if ((c | 32) >= 'a' && (c | 32) <= 'f') v = v * 16 + unsigned((c | 32) - 'a' + 10);
      else bad("bad \\u escape");
    }
    return v;
  }
  std::string string() {
    need('"');
    std::string out;
    while (true) {
      if (p >= s.size()) bad("unterminated string");
      char c = s[p++];
      if (c == '"') return out;
      if (uint8_t(c) < 0x20) bad("control character in string");
      if (c != '\\') {
        out += c;
        continue;
      }
      c = p < s.size() ? s[p++] : 0;
      switch (c) {
        case '"': case '\\': case '/': out += c; break;
        case 'b': out += '\b'; break;
        case 'f': out += '\f'; break;
        case 'n': out += '\n'; break;
        case 'r': out += '\r'; break;
        case 't': out += '\t'; break;
        case 'u': {
          unsigned u = hex4();
          // Emoji and friends arrive as two \u escapes that make one character.
          if (u >= 0xD800 && u < 0xDC00) {
            if (!word("\\u")) bad("lone surrogate");
            unsigned lo = hex4();
            if (lo < 0xDC00 || lo > 0xDFFF) bad("lone surrogate");
            u = 0x10000 + ((u - 0xD800) << 10) + (lo - 0xDC00);
          } else if (u >= 0xDC00 && u < 0xE000) {
            bad("lone surrogate");
          }
          if (u < 0x80) out += char(u);
          else if (u < 0x800) (out += char(0xC0 | u >> 6)) += char(0x80 | (u & 63));
          else if (u < 0x10000)
            ((out += char(0xE0 | u >> 12)) += char(0x80 | (u >> 6 & 63))) += char(0x80 | (u & 63));
          else
            (((out += char(0xF0 | u >> 18)) += char(0x80 | (u >> 12 & 63))) +=
             char(0x80 | (u >> 6 & 63))) += char(0x80 | (u & 63));
          break;
        }
        default: bad("bad escape");
      }
    }
  }
  Json value(int depth) {
    // Without a limit, a pile of [[[[ could overflow the stack.
    if (depth > 32) bad("nested too deeply");
    ws();
    if (p >= s.size()) bad("unexpected end");
    Json j;
    char c = s[p];
    if (c == '{') {
      p++;
      j.type = Json::Object;
      if (eat('}')) return j;
      do {
        ws();
        std::string k = string();
        need(':');
        j.fields.emplace_back(std::move(k), value(depth + 1));
      } while (eat(','));
      need('}');
    } else if (c == '[') {
      p++;
      j.type = Json::Array;
      if (eat(']')) return j;
      do j.items.push_back(value(depth + 1));
      while (eat(','));
      need(']');
    } else if (c == '"') {
      j.type = Json::String;
      j.str = string();
    } else if (word("true")) {
      j.type = Json::Bool;
      j.boolean = true;
    } else if (word("false")) {
      j.type = Json::Bool;
    } else if (!word("null")) {
      size_t start = p;
      while (p < s.size() && std::string_view("+-.eE0123456789").find(s[p]) != s.npos) p++;
      std::string num(s.substr(start, p - start));
      char* end = nullptr;
      j.type = Json::Number;
      j.number = std::strtod(num.c_str(), &end);
      if (num.empty() || *end) bad("unexpected token");
    }
    return j;
  }
};

}  // namespace

Json Json::parse(std::string_view text) {
  if (!validUtf8(text)) throw std::invalid_argument("invalid JSON: not UTF-8");
  Parser p{text};
  Json j = p.value(0);
  p.ws();
  if (p.p != text.size()) p.bad("trailing data");
  return j;
}

std::string quote(std::string_view s) {
  std::string out = "\"";
  for (char c : s) {
    if (c == '"' || c == '\\') (out += '\\') += c;
    else if (c == '\n') out += "\\n";
    else if (uint8_t(c) < 0x20) {
      char b[8];
      std::snprintf(b, sizeof b, "\\u%04x", c);
      out += b;
    } else out += c;
  }
  return out += '"';
}

bool validUtf8(std::string_view s) {
  for (size_t i = 0; i < s.size();) {
    uint8_t c = uint8_t(s[i]);
    int n = c < 0x80 ? 0 : c >> 5 == 6 ? 1 : c >> 4 == 14 ? 2 : c >> 3 == 30 ? 3 : -1;
    if (n < 0 || i + size_t(n) >= s.size()) return false;
    uint32_t v = n == 0 ? c : c & (0x3F >> n);
    for (int k = 1; k <= n; k++) {
      uint8_t d = uint8_t(s[i + size_t(k)]);
      if (d >> 6 != 2) return false;
      v = v << 6 | (d & 63);
    }
    // Reject characters written with more bytes than they need.
    static const uint32_t least[] = {0, 0x80, 0x800, 0x10000};
    if (v < least[n] || v > 0x10FFFF || (v >= 0xD800 && v < 0xE000)) return false;
    i += size_t(n) + 1;
  }
  return true;
}

}  // namespace kv
