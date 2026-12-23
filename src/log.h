// Checksums for the replication log.
#pragma once
#include <cstdint>
#include <string_view>

namespace kv {

uint32_t crc32(std::string_view data);

}  // namespace kv
