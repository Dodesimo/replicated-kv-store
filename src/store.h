// The key-value state machine. Deterministic: replicas that apply the same log
// prefix hold the same data and agree on which transactions aborted.
#pragma once
#include <algorithm>
#include <map>
#include <optional>
#include <string>

#include "log.h"

namespace kv {

class Store {
 public:
  // Applies a whole transaction, or nothing if any check fails. Checks see the
  // state before the transaction, wherever they appear in it.
  bool apply(const Entry& e) {
    // First look at every check, touching nothing.
    bool ok = std::all_of(e.ops.begin(), e.ops.end(), [&](const Op& op) {
      if (op.type != OpType::Check) return true;
      auto v = get(op.key);
      return op.absent ? !v : v == op.value;
    });
    if (!ok) return false;
    // All good, so now we can write.
    for (const Op& op : e.ops) {
      if (op.type == OpType::Put) data_[op.key] = op.value;
      if (op.type == OpType::Delete) data_.erase(op.key);
    }
    return true;
  }
  std::optional<std::string> get(const std::string& key) const {
    auto it = data_.find(key);
    if (it == data_.end()) return std::nullopt;
    return it->second;
  }
  const std::map<std::string, std::string>& data() const { return data_; }

 private:
  std::map<std::string, std::string> data_;
};

}  // namespace kv
