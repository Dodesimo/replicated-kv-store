#include "node.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <stdexcept>

#include "json.h"

namespace kv {
namespace {

using std::to_string;
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr size_t kMaxBatch = 1u << 20;

uint64_t nowMs() {
  return uint64_t(std::chrono::duration_cast<milliseconds>(Clock::now().time_since_epoch()).count());
}

Response failure(int status, const std::string& why) {
  return {status, "{\"error\":" + quote(why) + "}", "application/json", {}};
}

}  // namespace

Node::Node(Config cfg) : cfg_(std::move(cfg)) {
  std::filesystem::create_directories(cfg_.dataDir);
  wal_ = std::make_unique<Wal>(cfg_.dataDir + "/log.wal", cfg_.lockWaitMs);
  // Load the log, but don't apply it yet: we don't know what was committed.
  for (Entry& e : wal_->takeRecovered()) {
    std::string frame = encodeFrame(e);
    log_.push_back({std::move(e), std::move(frame)});
  }
  for (auto& id : cfg_.followers) followers_[id];
}

void Node::start() {
  port_ = server_.start(cfg_.host, cfg_.port, [this](const Request& r) { return route(r); });
  std::lock_guard lk(mu_);
  self_ = cfg_.advertise.empty() ? cfg_.host + ":" + to_string(port_) : cfg_.advertise;
  started_ = true;
  advanceCommit();
  worker_ = std::thread([this] { writerLoop(); });
}

void Node::stop() {
  {
    std::lock_guard lk(mu_);
    if (!started_) return;
    started_ = false;
    stopping_ = true;
  }
  cv_.notify_all();
  worker_.join();
  server_.stop();
}

uint64_t Node::lastIndex() const {
  std::lock_guard lk(mu_);
  return log_.size();
}
uint64_t Node::commitIndex() const {
  std::lock_guard lk(mu_);
  return commit_;
}
std::optional<std::string> Node::get(const std::string& key) const {
  std::lock_guard lk(mu_);
  return store_.get(key);
}
std::map<std::string, std::string> Node::snapshot() const {
  std::lock_guard lk(mu_);
  return store_.data();
}
// ---- commit -------------------------------------------------------------

void Node::applyUpTo(uint64_t index) {
  if (index <= commit_) return;
  while (commit_ < index) {
    Record& r = log_[commit_++];
    r.aborted = !store_.apply(r.entry);
  }
  cv_.notify_all();
}

// An entry is committed once a majority of the replicas, leader included, have
// it on disk. Only the leader decides this.
void Node::advanceCommit() {
  // Sort how far everyone got, highest first. The middle one is what a majority has.
  std::vector<uint64_t> have{log_.size()};
  for (auto& [id, f] : followers_) have.push_back(f.match);
  std::sort(have.rbegin(), have.rend());
  applyUpTo(have[have.size() / 2]);
}

// ---- leader -------------------------------------------------------------

TxnResult Node::submit(std::vector<Op> ops) {
  if (!cfg_.isLeader()) throw std::logic_error("submit on a follower");
  auto p = std::make_shared<Pending>();
  p->ops = std::move(ops);
  std::unique_lock lk(mu_);
  queue_.push_back(p);
  cv_.notify_all();
  // Now wait until the entry is both in the log and committed.
  auto done = [&] { return p->index && commit_ >= p->index; };
  cv_.wait_for(lk, milliseconds(cfg_.commitTimeoutMs), [&] { return stopping_ || done(); });
  if (!done()) return {Outcome::Pending, p->index};
  return {log_[p->index - 1].aborted ? Outcome::Aborted : Outcome::Committed, p->index};
}

// The only thread that appends to the leader's log. Transactions that arrive
// while one fsync runs share the next one.
void Node::writerLoop() {
  std::unique_lock lk(mu_);
  while (true) {
    cv_.wait(lk, [&] { return stopping_ || !queue_.empty(); });
    if (stopping_) return;
    std::deque<std::shared_ptr<Pending>> batch;
    // Grab everything that's waiting, so one fsync pays for all of it.
    batch.swap(queue_);
    uint64_t first = log_.size() + 1;
    uint32_t prev = log_.empty() ? 0 : log_.back().entry.crc;
    // Disk is slow. Let readers and followers carry on meanwhile.
    lk.unlock();

    std::vector<Record> records;
    std::string bytes;
    for (auto& p : batch) {
      Record r;
      r.entry.index = first + records.size();
      r.entry.prevCrc = prev;
      r.entry.ops = p->ops;
      r.frame = encodeFrame(r.entry);
      prev = r.entry.crc;
      bytes += r.frame;
      records.push_back(std::move(r));
    }
    try {
      wal_->append(bytes);
    } catch (const std::exception& e) {
      // After a failed write or fsync the file's state is unknown. Crashing and
      // recovering from disk is the only safe way on.
      std::fprintf(stderr, "[%s] fatal: %s\n", cfg_.id.c_str(), e.what());
      std::abort();
    }

    lk.lock();
    for (size_t i = 0; i < batch.size(); i++) {
      batch[i]->index = first + i;
      log_.push_back(std::move(records[i]));
    }
    advanceCommit();
    cv_.notify_all();
  }
}

Response Node::handleReplicate(const Request& req) {
  if (!cfg_.isLeader()) return failure(421, "not the leader");
  std::string id = req.param("follower");
  uint64_t from = req.number("from", 0), known = req.number("commit", 0);
  std::unique_lock lk(mu_);
  auto it = followers_.find(id);
  if (it == followers_.end()) return failure(403, "unknown follower " + id);
  if (from == 0) return failure(400, "from must be at least 1");
  Follower& f = it->second;
  f.addr = req.param("addr");
  f.lastSeenMs = nowMs();
  if (from > log_.size() + 1) return failure(409, id + " is ahead of the leader");
  // Asking for `from` means everything before it is safely on that follower's disk.
  f.match = from - 1;
  f.commit = known;
  advanceCommit();

  // Long poll: answer when there is something new to say.
  cv_.wait_for(lk, milliseconds(cfg_.pollMs),
               [&] { return stopping_ || log_.size() >= from || commit_ > known; });
  if (stopping_) return failure(503, "shutting down");
  Response res;
  res.type = "application/octet-stream";
  // Send as much as fits, but always at least one entry.
  uint64_t next = from;
  while (next <= log_.size() && (next == from || res.body.size() + log_[next - 1].frame.size() <= kMaxBatch))
    res.body += log_[next++ - 1].frame;
  f.lastSeenMs = nowMs();
  res.headers = {{"X-Commit", to_string(commit_)}};
  return res;
}

// ---- HTTP API -----------------------------------------------------------

Response Node::route(const Request& req) {
  if (req.method == "GET" && req.path == "/replicate") return handleReplicate(req);
  return failure(404, "no such endpoint");
}

}  // namespace kv
