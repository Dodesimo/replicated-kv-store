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
#include "trace.h"

// cpp-httplib is only included by node.cpp, which keeps the build fast.
namespace httplib {
struct Request;
struct Response;
class Server;
class Client;
}  // namespace httplib

namespace kv {

using Request = httplib::Request;
using Response = httplib::Response;

// Whole decimal number with nothing around it; throws std::invalid_argument.
uint64_t parseNumber(const std::string& s);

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
  ~Node();
  void start();
  void stop();

  int port() const { return port_; }
  uint64_t lastIndex() const;
  uint64_t commitIndex() const;
  std::optional<std::string> get(const std::string& key) const;
  std::map<std::string, std::string> snapshot() const;
  std::string error() const;
  Trace& trace() { return trace_; }

  // Leader only. Pending means the entry was not acknowledged by a quorum in
  // time: it stays in the log and commits once enough followers return.
  TxnResult submit(std::vector<Op> ops, const std::string& msg = "");

  // Fault injection, follower only.
  void setPartitioned(bool on);
  void setDelay(int ms);

 private:
  struct Record {
    Entry entry;
    std::string frame;
    bool aborted = false;  // meaningful once committed
  };
  struct Pending {
    std::vector<Op> ops;
    std::string msg;
    uint64_t index = 0;
  };
  struct Follower {
    std::string addr;
    uint64_t match = 0;   // highest index known to be on its disk
    uint64_t commit = 0;  // commit index it reported
    uint64_t lastSeenMs = 0;
    bool diverged = false;
  };

  Response handle(const Request& req);
  Response route(const Request& req);
  Response handleTxn(std::vector<Op> ops);
  Response handleRead(const std::string& key);
  Response handleReplicate(const Request& req);
  Response statusJson() const;
  Response logJson(uint64_t from, uint64_t limit) const;
  void writerLoop();
  void followLoop();
  void followOnce();
  void advanceCommit();              // needs mu_
  void applyUpTo(uint64_t index);    // needs mu_
  bool ready() const { return commit_ >= bootLast_; }

  const Config cfg_;
  Trace trace_;
  std::unique_ptr<Wal> wal_;  // used only by the writer / follower thread
  std::unique_ptr<httplib::Server> server_;
  std::thread listener_;
  int port_ = 0;
  std::string self_;

  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false, started_ = false;
  std::vector<Record> log_;  // every entry in it is on local disk
  uint64_t commit_ = 0;      // entries up to here are committed and applied
  uint64_t bootLast_ = 0;    // reads are refused until the recovered log is applied
  Store store_;
  std::string error_;
  std::deque<std::shared_ptr<Pending>> queue_;
  std::map<std::string, Follower> followers_;
  bool partitioned_ = false;
  int delayMs_ = 0;
  std::unique_ptr<httplib::Client> client_;  // follower only
  std::thread worker_;
  std::atomic<bool> workerDone_{false};
};

}  // namespace kv
