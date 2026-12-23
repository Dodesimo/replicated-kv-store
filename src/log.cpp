#include "log.h"

#include <array>

namespace kv {
namespace {

// Little endian by hand, so the file reads the same on any machine.
void putInt(std::string& s, uint64_t v, int bytes) {
  for (int i = 0; i < bytes; i++) s.push_back(char(v >> (8 * i)));
}
void putStr(std::string& s, const std::string& v) {
  putInt(s, v.size(), 4);
  s += v;
}

// Reads fields off a buffer. Once something doesn't fit, ok goes false and stays false.
struct Reader {
  std::string_view b;
  size_t p = 0;
  bool ok = true;
  uint64_t num(int bytes) {
    if (!ok || b.size() - p < size_t(bytes)) return ok = false, 0;
    uint64_t v = 0;
    for (int i = 0; i < bytes; i++) v |= uint64_t(uint8_t(b[p + i])) << (8 * i);
    p += bytes;
    return v;
  }
  std::string str() {
    size_t n = num(4);
    if (!ok || b.size() - p < n) return ok = false, std::string();
    std::string s(b.substr(p, n));
    p += n;
    return s;
  }
};

}  // namespace

uint32_t crc32(std::string_view data) {
  // Precompute the 256 byte values once, then it's one lookup per byte.
  static const auto table = [] {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; i++) {
      uint32_t c = i;
      for (int k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
      t[i] = c;
    }
    return t;
  }();
  uint32_t c = 0xFFFFFFFFu;
  for (unsigned char ch : data) c = table[(c ^ ch) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFu;
}

std::string encodeFrame(Entry& e) {
  std::string p;
  putInt(p, e.index, 8);
  putInt(p, e.prevCrc, 4);
  putInt(p, e.ops.size(), 4);
  for (const Op& op : e.ops) {
    putInt(p, uint8_t(op.type), 1);
    putInt(p, op.absent, 1);
    putStr(p, op.key);
    putStr(p, op.value);
  }
  e.crc = crc32(p);
  std::string frame;
  frame.reserve(p.size() + 8);
  putInt(frame, p.size(), 4);
  putInt(frame, e.crc, 4);
  return frame += p;
}

Decode decodeFrame(std::string_view buf, size_t& pos, Entry& out) {
  Reader head{buf.substr(pos)};
  size_t len = head.num(4);
  uint32_t crc = uint32_t(head.num(4));
  if (!head.ok) return Decode::Incomplete;
  if (len > kMaxFrame) return Decode::Corrupt;
  if (buf.size() - pos - 8 < len) return Decode::Incomplete;
  std::string_view payload = buf.substr(pos + 8, len);
  if (crc32(payload) != crc) return Decode::Corrupt;

  Reader r{payload};
  Entry e;
  e.crc = crc;
  e.index = r.num(8);
  e.prevCrc = uint32_t(r.num(4));
  size_t n = r.num(4);
  for (size_t i = 0; i < n && r.ok; i++) {
    Op op;
    uint64_t type = r.num(1);
    if (type < 1 || type > 3) return Decode::Corrupt;
    op.type = OpType(type);
    op.absent = r.num(1);
    op.key = r.str();
    op.value = r.str();
    e.ops.push_back(std::move(op));
  }
  if (!r.ok || r.p != payload.size()) return Decode::Corrupt;
  out = std::move(e);
  pos += 8 + len;
  return Decode::Ok;
}

}  // namespace kv
