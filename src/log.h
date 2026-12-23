// The replication log: entry format, checksums and the durable write-ahead file.
#pragma once
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace kv {

enum class OpType : uint8_t { Put = 1, Delete = 2, Check = 3 };

struct Op {
  OpType type = OpType::Put;
  std::string key;
  std::string value;    // Put: new value. Check: value the key must have.
  bool absent = false;  // Check only: the key must not exist.
  bool operator==(const Op&) const = default;
};

// One log entry is one transaction. It is written, replicated, committed and
// applied as a unit, which is what makes multi-key writes atomic.
struct Entry {
  uint64_t index = 0;    // 1-based position in the log
  uint32_t prevCrc = 0;  // crc of the preceding entry (0 for the first)
  uint32_t crc = 0;      // crc of this entry; covers prevCrc, so entries form a chain
  std::vector<Op> ops;
};

inline constexpr size_t kMaxFrame = 16u << 20;

uint32_t crc32(std::string_view data);

// Frame layout (little endian): u32 payload length | u32 crc32(payload) | payload.
// The same bytes go to disk and over the wire. Sets e.crc.
std::string encodeFrame(Entry& e);

enum class Decode { Ok, Incomplete, Corrupt };
// Decodes the frame at buf[pos]. Advances pos only on Ok.
Decode decodeFrame(std::string_view buf, size_t& pos, Entry& out);

// Append-only file. append() returns only once the bytes are on stable storage.
class Wal {
 public:
  // Opens or creates the file and recovers its entries. An incomplete final
  // record (crash during append) is cut off; damage anywhere else throws.
  // If another process holds the file, waits up to lockWaitMs, then throws.
  explicit Wal(const std::string& path, int lockWaitMs = 0);
  ~Wal();
  Wal(const Wal&) = delete;
  Wal& operator=(const Wal&) = delete;

  std::vector<Entry> takeRecovered() { return std::move(recovered_); }
  size_t truncatedBytes() const { return truncated_; }
  void append(std::string_view frames);

 private:
  void recover();
  std::string path_;
  int fd_ = -1;
  std::vector<Entry> recovered_;
  size_t truncated_ = 0;
};

}  // namespace kv
