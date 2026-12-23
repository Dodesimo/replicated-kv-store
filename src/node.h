// A replica: either the single leader or a follower.
//
// Leader:   client txn -> append to log + fsync -> wait for a quorum -> apply -> reply.
// Follower: loops "give me the log from index N". Asking for N tells the leader
//           that everything before N is on this follower's disk.
#pragma once
#include <atomic>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "log.h"
#include "store.h"

namespace kv {

struct Config {
  std::string id;
  std::string dataDir;
  std::string host = "127.0.0.1";
  int port = 0;
  std::string advertise;               // host:port others should use; default host:port
  std::vector<std::string> followers;  // leader only: ids of all followers
  std::string leaderHost;              // follower only
  int leaderPort = 0;                  // follower only
  int commitTimeoutMs = 5000;          // how long a client waits for a quorum
  int pollMs = 10000;                  // how long the leader parks an idle log read
  int lockWaitMs = 0;                  // how long to wait for a previous process to exit
  bool isLeader() const { return leaderHost.empty(); }
};

enum class Outcome { Committed, Aborted, Pending };
struct TxnResult {
  Outcome outcome;
  uint64_t index;  // 0 if not yet in the log
};

class Node {
 public:
  explicit Node(Config cfg);  // recovers the log; throws if it is damaged
  ~Node() { stop(); }
  void start();
  void stop();

  uint64_t lastIndex() const;
  uint64_t commitIndex() const;
  std::optional<std::string> get(const std::string& key) const;
  std::map<std::string, std::string> snapshot() const;

  // Leader only. Pending means the entry was not acknowledged by a quorum in
  // time: it stays in the log and commits once enough followers return.
  TxnResult submit(std::vector<Op> ops);

 private:
  struct Record {
    Entry entry;
    std::string frame;
    bool aborted = false;  // meaningful once committed
  };
  struct Pending {
    std::vector<Op> ops;
    uint64_t index = 0;
  };
  void writerLoop();
  void advanceCommit();              // needs mu_
  void applyUpTo(uint64_t index);    // needs mu_

  const Config cfg_;
  std::unique_ptr<Wal> wal_;  // used only by the writer / follower thread

  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false, started_ = false;
  std::vector<Record> log_;  // every entry in it is on local disk
  uint64_t commit_ = 0;      // entries up to here are committed and applied
  Store store_;
  std::deque<std::shared_ptr<Pending>> queue_;
  std::thread worker_;
};

}  // namespace kv
