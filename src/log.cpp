#include "log.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <stdexcept>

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

[[noreturn]] void fail(const std::string& what) {
  throw std::runtime_error(what + ": " + std::strerror(errno));
}

// write() only reaches the OS cache. This is what makes the data survive a power cut.
void syncFd(int fd, const std::string& path) {
#ifdef F_FULLFSYNC
  // On macOS fsync() alone leaves data in the drive's cache.
  if (fcntl(fd, F_FULLFSYNC) == 0) return;
#endif
  if (fsync(fd) != 0) fail("fsync " + path);
}

// Is there an intact record with a higher index somewhere after the bad one at start?
// Its length can't be trusted to say where the next record begins, so try every byte.
bool intactRecordAfter(std::string_view data, size_t start, uint64_t badIndex) {
  constexpr size_t kMinFrame = 24;  // length, crc, index, prevCrc, op count
  uint64_t mostRecords = (data.size() - start) / kMinFrame;
  for (size_t p = start + 1; p + kMinFrame <= data.size(); p++) {
    // A plausible index is rare, which keeps this from checksumming at every byte.
    uint64_t index = Reader{data.substr(p + 8)}.num(8);
    if (index <= badIndex || index - badIndex > mostRecords) continue;
    Entry e;
    size_t pos = p;
    if (decodeFrame(data, pos, e) == Decode::Ok) return true;
  }
  return false;
}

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

Wal::Wal(const std::string& path, int lockWaitMs) : path_(path) {
  fd_ = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (fd_ < 0) fail("open " + path);
  try {
    for (; flock(fd_, LOCK_EX | LOCK_NB) != 0; lockWaitMs -= 50) {
      if (lockWaitMs <= 0) throw std::runtime_error(path + " is in use by another process");
      usleep(50000);
    }
    // A synced file is no use if its name never made it to disk.
    std::string dir = std::filesystem::path(path).parent_path().string();
    if (dir.empty()) dir = ".";
    int d = open(dir.c_str(), O_RDONLY | O_CLOEXEC);
    if (d >= 0) {
      fsync(d);
      close(d);
    }
    recover();
  } catch (...) {
    close(fd_);
    throw;
  }
}

Wal::~Wal() { close(fd_); }

void Wal::recover() {
  std::string data;
  char buf[65536];
  for (ssize_t n; (n = read(fd_, buf, sizeof buf)) != 0;) {
    if (n < 0) {
      if (errno == EINTR) continue;
      fail("read " + path_);
    }
    data.append(buf, size_t(n));
  }
  // Walk the file front to back, checking that each record links to the last one.
  size_t pos = 0;
  uint32_t prev = 0;
  while (pos < data.size()) {
    size_t start = pos;
    Entry e;
    Decode d = decodeFrame(data, pos, e);
    if (d == Decode::Ok) {
      if (e.index != recovered_.size() + 1 || e.prevCrc != prev)
        throw std::runtime_error(path_ + ": broken chain at byte " + std::to_string(start));
      prev = e.crc;
      recovered_.push_back(std::move(e));
      continue;
    }
    // A bad record is a torn write only if it is the last thing in the file.
    // Otherwise good data was damaged, and cutting it off would lose commits.
    if (d == Decode::Corrupt) {
      Reader r{std::string_view(data).substr(start)};
      size_t len = r.num(4);
      if (len > kMaxFrame || start + 8 + len != data.size())
        throw std::runtime_error(path_ + ": corrupt record at byte " + std::to_string(start));
    }
    // A damaged length can make a record in the middle look like the last one.
    if (intactRecordAfter(data, start, recovered_.size() + 1))
      throw std::runtime_error(path_ + ": corrupt record at byte " + std::to_string(start));
    truncated_ = data.size() - start;
    if (ftruncate(fd_, off_t(start)) != 0) fail("truncate " + path_);
    syncFd(fd_, path_);
    pos = start;
    break;
  }
  if (lseek(fd_, off_t(pos), SEEK_SET) < 0) fail("seek " + path_);
}

void Wal::append(std::string_view frames) {
  // write() may take only part of it, so keep going until it's all out.
  while (!frames.empty()) {
    ssize_t n = write(fd_, frames.data(), frames.size());
    if (n < 0) {
      if (errno == EINTR) continue;
      fail("write " + path_);
    }
    frames.remove_prefix(size_t(n));
  }
  syncFd(fd_, path_);
}

}  // namespace kv
