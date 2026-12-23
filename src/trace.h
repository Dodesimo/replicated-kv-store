// Records what a node does, for the sequence diagram.
//
// Events are stamped with a hybrid logical clock: wall time in microseconds,
// pushed forward when needed so that a receive always sorts after its send.
// Sorting the events of every node by stamp therefore never shows an effect
// before its cause, even if the machines' clocks disagree.
#pragma once
#include <chrono>
#include <cstdint>
#include <deque>
#include <mutex>
#include <random>
#include <string>

#include "json.h"

namespace kv {

struct Event {
  std::string kind;  // send | recv | append | commit | apply | note
  std::string msg;   // message id; the send and the recv of one message share it
  std::string type;  // write | reply | read | value | fetch | entries
  std::string peer;  // other end of a message
  uint64_t first = 0, last = 0;  // log range concerned (first > last: none)
  uint64_t commit = 0;           // commit index known at that point
  std::string text;
  uint64_t seq = 0, time = 0;
};

class Trace {
 public:
  Trace() {
    // A fresh id per run, so message ids from before a restart never clash.
    std::random_device rd;
    static const char* hex = "0123456789abcdef";
    for (int i = 0; i < 8; i++) boot_ += hex[rd() % 16];
  }
  const std::string& boot() const { return boot_; }
  std::string newMessage() {
    std::lock_guard lk(mu_);
    return boot_ + "-" + std::to_string(++messages_);
  }
  // Records an event and returns its stamp. For a recv, pass the sender's stamp.
  uint64_t add(Event e, uint64_t seen = 0) {
    std::lock_guard lk(mu_);
    uint64_t now = uint64_t(std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::system_clock::now().time_since_epoch()).count());
    // Never go backwards, and always land after whatever we just heard about.
    clock_ = std::max({clock_ + 1, seen + 1, now});
    e.time = clock_;
    e.seq = ++seq_;
    events_.push_back(std::move(e));
    // Only the recent past is interesting, so old events fall off.
    if (events_.size() > kKeep) events_.pop_front();
    return clock_;
  }
  std::string json(uint64_t since) const {
    std::lock_guard lk(mu_);
    std::string out = "{\"boot\":" + quote(boot_) + ",\"seq\":" + std::to_string(seq_) + ",\"events\":[";
    bool comma = false;
    for (const Event& e : events_) {
      if (e.seq <= since) continue;
      if (comma) out += ',';
      comma = true;
      out += "{\"seq\":" + std::to_string(e.seq) + ",\"time\":" + std::to_string(e.time) +
             ",\"kind\":" + quote(e.kind) + ",\"msg\":" + quote(e.msg) + ",\"type\":" + quote(e.type) +
             ",\"peer\":" + quote(e.peer) + ",\"first\":" + std::to_string(e.first) +
             ",\"last\":" + std::to_string(e.last) + ",\"commit\":" + std::to_string(e.commit) +
             ",\"text\":" + quote(e.text) + "}";
    }
    return out + "]}";
  }

 private:
  static constexpr size_t kKeep = 4000;
  mutable std::mutex mu_;
  std::string boot_;
  std::deque<Event> events_;
  uint64_t seq_ = 0, clock_ = 0, messages_ = 0;
};

}  // namespace kv
