// The key-value state machine. Deterministic: replicas that apply the same log
// prefix hold the same data.
#pragma once
#include <algorithm>
#include <map>
#include <optional>
#include <string>

#include "log.h"

namespace kv {

class Store {
 public:
  // Applies a whole transaction.
  void apply(const Entry& e) {
    for (const Op& op : e.ops) {
      if (op.type == OpType::Put) data_[op.key] = op.value;
      if (op.type == OpType::Delete) data_.erase(op.key);
    }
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
