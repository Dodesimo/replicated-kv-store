#include "node.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <stdexcept>

namespace kv {
namespace {

using std::chrono::milliseconds;

}  // namespace

Node::Node(Config cfg) : cfg_(std::move(cfg)) {
  std::filesystem::create_directories(cfg_.dataDir);
  wal_ = std::make_unique<Wal>(cfg_.dataDir + "/log.wal", cfg_.lockWaitMs);
  // Load the log, but don't apply it yet: we don't know what was committed.
  for (Entry& e : wal_->takeRecovered()) {
    std::string frame = encodeFrame(e);
    log_.push_back({std::move(e), std::move(frame)});
  }
}

void Node::start() {
  std::lock_guard lk(mu_);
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

void Node::advanceCommit() {
  applyUpTo(log_.size());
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

}  // namespace kv
