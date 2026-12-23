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
const char kRecovering[] = "recovering: the log is not confirmed committed yet";

uint64_t nowMs() {
  return uint64_t(std::chrono::duration_cast<milliseconds>(Clock::now().time_since_epoch()).count());
}

Response failure(int status, const std::string& why) {
  return {status, "{\"error\":" + quote(why) + "}", "application/json", {}};
}

std::string shorten(std::string s) {
  if (s.size() <= 40) return s;
  size_t n = 38;
  while (n && (uint8_t(s[n]) >> 6) == 2) n--;  // do not split a UTF-8 character
  return s.substr(0, n) + "…";
}

std::string describe(const std::vector<Op>& ops) {
  std::string out;
  for (const Op& op : ops) {
    if (!out.empty()) out += ", ";
    if (op.type == OpType::Put) out += "put " + op.key + "=" + op.value;
    if (op.type == OpType::Delete) out += "delete " + op.key;
    if (op.type == OpType::Check) out += "check " + op.key + (op.absent ? " absent" : "=" + op.value);
    if (out.size() > 40) break;
  }
  return shorten(out);
}

std::string opJson(const Op& op) {
  const char* name = op.type == OpType::Put ? "put" : op.type == OpType::Delete ? "delete" : "check";
  std::string out = std::string("{\"op\":\"") + name + "\",\"key\":" + quote(op.key);
  if (op.type != OpType::Delete) out += ",\"value\":" + (op.absent ? "null" : quote(op.value));
  return out + "}";
}

// {"ops":[{"op":"put","key":"k","value":"v"},{"op":"delete","key":"k"},
//         {"op":"check","key":"k","value":"v" or null}]}
std::vector<Op> parseTxn(const std::string& body) {
  Json j;
  try {
    j = Json::parse(body);
  } catch (const Json::parse_error& e) {
    throw std::invalid_argument("invalid JSON at byte " + to_string(e.byte));
  } catch (const Json::exception&) {  // for example a number too big to store
    throw std::invalid_argument("invalid JSON");
  }
  // find() gives end() when j isn't an object, so odd input falls through safely.
  auto list = j.find("ops");
  if (list == j.end() || !list->is_array() || list->empty())
    throw std::invalid_argument("expected a non-empty ops array");
  std::vector<Op> ops;
  for (const Json& item : *list) {
    auto name = item.find("op"), key = item.find("key"), value = item.find("value");
    if (name == item.end() || key == item.end() || !key->is_string() || key->get_ref<const std::string&>().empty())
      throw std::invalid_argument("each op needs an op name and a non-empty string key");
    Op op;
    op.key = *key;
    if (*name == "put") op.type = OpType::Put;
    else if (*name == "delete") op.type = OpType::Delete;
    else if (*name == "check") op.type = OpType::Check;
    else throw std::invalid_argument("op must be put, delete or check");
    if (op.type != OpType::Delete) {
      if (value != item.end() && value->is_string()) op.value = *value;
      else if (op.type == OpType::Check && value != item.end() && value->is_null()) op.absent = true;
      else throw std::invalid_argument("value must be a string (or null in a check)");
    }
    ops.push_back(std::move(op));
  }
  return ops;
}

// Browsers send Origin on cross-site requests. Only pages served from this
// machine, or by this node, may talk to it.
bool originAllowed(const std::string& origin, const std::string& host) {
  size_t p = origin.find("://");
  if (p == std::string::npos) return false;
  std::string h = origin.substr(p + 3);
  if (h == host) return true;
  h = h.substr(0, h.rfind(':'));
  return h == "127.0.0.1" || h == "localhost";
}

std::string header(const Headers& h, const std::string& name) {
  auto it = h.find(name);
  return it == h.end() ? "" : it->second;
}

const char kUi[] =
#include "ui.inc"
    ;

}  // namespace

Node::Node(Config cfg) : cfg_(std::move(cfg)) {
  std::filesystem::create_directories(cfg_.dataDir);
  wal_ = std::make_unique<Wal>(cfg_.dataDir + "/log.wal", cfg_.lockWaitMs);
  // Load the log, but don't apply it yet: we don't know what was committed.
  for (Entry& e : wal_->takeRecovered()) {
    std::string frame = encodeFrame(e);
    log_.push_back({std::move(e), std::move(frame)});
  }
  bootLast_ = log_.size();
  for (auto& id : cfg_.followers) followers_[id];
  if (!log_.empty() || wal_->truncatedBytes())
    trace_.add({"note", "", "", "", 1, log_.size(), 0,
                "recovered " + to_string(log_.size()) + " entries" +
                    (wal_->truncatedBytes() ? ", cut a torn record" : "")});
}

void Node::start() {
  port_ = server_.start(cfg_.host, cfg_.port, [this](const Request& r) { return handle(r); });
  std::lock_guard lk(mu_);
  self_ = cfg_.advertise.empty() ? cfg_.host + ":" + to_string(port_) : cfg_.advertise;
  started_ = true;
  if (cfg_.isLeader()) {
    advanceCommit();
    worker_ = std::thread([this] { writerLoop(); });
  } else {
    client_ = std::make_unique<HttpClient>(cfg_.leaderHost, cfg_.leaderPort, cfg_.pollMs + 5000);
    worker_ = std::thread([this] { followLoop(); });
  }
}

void Node::stop() {
  {
    std::lock_guard lk(mu_);
    if (!started_) return;
    started_ = false;
    stopping_ = true;
    // The follower is probably parked in a long poll, so cut that short.
    if (client_) client_->abort();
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
std::string Node::error() const {
  std::lock_guard lk(mu_);
  return error_;
}

// ---- commit -------------------------------------------------------------

void Node::applyUpTo(uint64_t index) {
  if (index <= commit_) return;
  uint64_t first = commit_ + 1;
  std::string aborted;
  while (commit_ < index) {
    Record& r = log_[commit_++];
    r.aborted = !store_.apply(r.entry);
    if (r.aborted) aborted += " #" + to_string(commit_);
  }
  trace_.add({cfg_.isLeader() ? "commit" : "apply", "", "", "", first, commit_, commit_,
              aborted.empty() ? "" : "aborted" + aborted});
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

TxnResult Node::submit(std::vector<Op> ops, const std::string& msg) {
  if (!cfg_.isLeader()) throw std::logic_error("submit on a follower");
  auto p = std::make_shared<Pending>();
  p->ops = std::move(ops);
  p->msg = msg;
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
    std::string bytes, msgs;
    for (auto& p : batch) {
      Record r;
      r.entry.index = first + records.size();
      r.entry.prevCrc = prev;
      r.entry.ops = p->ops;
      r.frame = encodeFrame(r.entry);
      prev = r.entry.crc;
      bytes += r.frame;
      msgs += (records.empty() ? "" : ",") + p->msg;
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
    trace_.add({"append", msgs, "", "", first, log_.size(), commit_, ""});
    advanceCommit();
    cv_.notify_all();
  }
}

Response Node::handleReplicate(const Request& req) {
  if (!cfg_.isLeader()) return failure(421, "not the leader");
  std::string id = req.param("follower"), msg = req.param("msg");
  uint64_t from = req.number("from", 0), known = req.number("commit", 0), crc = req.number("crc", 0);
  std::unique_lock lk(mu_);
  auto it = followers_.find(id);
  if (it == followers_.end()) return failure(403, "unknown follower " + id);
  if (from == 0) return failure(400, "from must be at least 1");
  Follower& f = it->second;
  f.addr = req.param("addr");
  f.lastSeenMs = nowMs();
  // The crcs form a chain, so equal crcs at one index mean equal logs up to it.
  f.diverged = from - 1 > log_.size() || (from > 1 && log_[from - 2].entry.crc != crc);
  if (f.diverged) {
    f.match = 0;
    return failure(409, "log of " + id + " does not match the leader's");
  }
  trace_.add({"recv", msg, "fetch", id, from, from - 1, known, ""}, req.number("time", 0));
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
  uint64_t time = trace_.add({"send", msg + "r", "entries", id, from, next - 1, commit_,
                              next == from && commit_ == known ? "idle" : ""});
  res.headers = {{"X-Commit", to_string(commit_)}, {"X-Time", to_string(time)}};
  return res;
}

// ---- follower -----------------------------------------------------------

void Node::followLoop() {
  while (true) {
    {
      std::unique_lock lk(mu_);
      cv_.wait(lk, [&] { return stopping_ || !partitioned_; });
      if (stopping_) return;
    }
    int pause = 0;
    try {
      followOnce(*client_);
    } catch (const std::exception& e) {
      client_->close();
      std::lock_guard lk(mu_);
      if (!partitioned_) error_ = e.what();
      pause = 1000;
    }
    if (pause) {
      std::unique_lock lk(mu_);
      cv_.wait_for(lk, milliseconds(pause), [&] { return stopping_; });
    }
  }
}

void Node::followOnce(HttpClient& client) {
  client.connect();
  uint64_t from, known;
  uint32_t crc;
  std::string self;
  {
    std::lock_guard lk(mu_);
    if (stopping_ || partitioned_) return;
    from = log_.size() + 1;
    known = commit_;
    crc = log_.empty() ? 0 : log_.back().entry.crc;
    self = self_;
  }
  std::string msg = trace_.newMessage();
  uint64_t time = trace_.add({"send", msg, "fetch", "leader", from, from - 1, known, ""});
  Response res = client.request(
      "GET", "/replicate?follower=" + urlEncode(cfg_.id) + "&addr=" + urlEncode(self) + "&from=" + to_string(from) +
                 "&crc=" + to_string(crc) + "&commit=" + to_string(known) + "&msg=" + msg + "&time=" + to_string(time));
  if (res.status != 200) {
    throw std::runtime_error(Json::parse(res.body).value("error", "leader answered " + to_string(res.status)));
  }
  {
    std::unique_lock lk(mu_);
    if (delayMs_) cv_.wait_for(lk, milliseconds(delayMs_), [&] { return stopping_ || partitioned_; });
    if (stopping_ || partitioned_) {  // the answer is lost
      client.close();
      return;
    }
  }

  uint64_t leaderCommit = parseNumber(header(res.headers, "x-commit"));
  // Trust nothing off the network: check every entry before it touches our log.
  std::vector<Record> records;
  for (size_t pos = 0; pos < res.body.size();) {
    size_t start = pos;
    Record r;
    if (decodeFrame(res.body, pos, r.entry) != Decode::Ok || r.entry.index != from + records.size() ||
        r.entry.prevCrc != crc)
      throw std::runtime_error("leader sent a damaged log entry");
    crc = r.entry.crc;
    r.frame = res.body.substr(start, pos - start);
    records.push_back(std::move(r));
  }
  uint64_t last = from - 1 + records.size();
  trace_.add({"recv", msg + "r", "entries", "leader", from, last, leaderCommit,
              records.empty() && leaderCommit == known ? "idle" : ""},
             parseNumber(header(res.headers, "x-time")));
  // Disk first, memory second. Our next request will promise that we have these.
  if (!records.empty()) {
    try {
      wal_->append(res.body);
    } catch (const std::exception& e) {
      std::fprintf(stderr, "[%s] fatal: %s\n", cfg_.id.c_str(), e.what());
      std::abort();
    }
  }
  std::lock_guard lk(mu_);
  error_.clear();
  if (!records.empty()) {
    for (Record& r : records) log_.push_back(std::move(r));
    trace_.add({"append", "", "", "", from, last, commit_, ""});
  }
  // The leader may have committed further than what fit in this batch.
  applyUpTo(std::min(leaderCommit, last));
}

void Node::setPartitioned(bool on) {
  std::lock_guard lk(mu_);
  if (partitioned_ == on) return;
  partitioned_ = on;
  trace_.add({"note", "", "", "", 1, 0, commit_, on ? "disconnected" : "reconnected"});
  if (on && client_) client_->abort();
  cv_.notify_all();
}

void Node::setDelay(int ms) {
  std::lock_guard lk(mu_);
  delayMs_ = ms;
}

// ---- HTTP API -----------------------------------------------------------

Response Node::handle(const Request& req) {
  std::string origin = header(req.headers, "origin");
  // No Origin means curl or another node, not a web page.
  if (origin.empty()) return route(req);
  if (!originAllowed(origin, header(req.headers, "host"))) return failure(403, "origin not allowed");
  Response res = req.method == "OPTIONS" ? Response{204, "", "text/plain", {}} : route(req);
  res.headers["Access-Control-Allow-Origin"] = origin;
  res.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE";
  res.headers["Access-Control-Allow-Headers"] = "Content-Type";
  res.headers["Vary"] = "Origin";
  return res;
}

Response Node::route(const Request& req) {
  const std::string &m = req.method, &path = req.path;
  if (m == "GET" && path == "/") return {200, kUi, "text/html; charset=utf-8", {{"Cache-Control", "no-store"}}};
  if (m == "GET" && path == "/status") return statusJson();
  if (m == "GET" && path == "/trace") return {200, trace_.json(req.number("since", 0)), "application/json", {}};
  if (m == "GET" && path == "/log") return logJson(req.number("from", 1), req.number("limit", 100));
  if (m == "GET" && path == "/replicate") return handleReplicate(req);
  if (m == "POST" && path == "/txn") return handleTxn(parseTxn(req.body));
  if (m == "GET" && path == "/kv") {
    uint64_t limit = req.number("limit", 1000);
    std::lock_guard lk(mu_);
    if (!ready()) return failure(503, kRecovering);
    std::string out = "{\"applied\":" + to_string(commit_) + ",\"total\":" + to_string(store_.data().size()) + ",\"data\":{";
    bool comma = false;
    for (auto& [k, v] : store_.data()) {
      if (limit-- == 0) break;
      out += (comma ? "," : "") + quote(k) + ":" + quote(v);
      comma = true;
    }
    return {200, out + "}}", "application/json", {}};
  }
  if (path.rfind("/kv/", 0) == 0 && path.size() > 4) {
    std::string key = urlDecode(path.substr(4));
    if (!validUtf8(key) || !validUtf8(req.body)) return failure(400, "keys and values must be UTF-8");
    if (m == "GET") return handleRead(key);
    if (m == "PUT") return handleTxn({{OpType::Put, key, req.body}});
    if (m == "DELETE") return handleTxn({{OpType::Delete, key, ""}});
  }
  if (m == "POST" && (path == "/admin/partition" || path == "/admin/delay")) {
    if (cfg_.isLeader()) return failure(400, "faults can only be injected on followers");
    if (path == "/admin/partition") setPartitioned(req.number("on", 1) != 0);
    else setDelay(int(std::min<uint64_t>(req.number("ms", 0), 10000)));
    return statusJson();
  }
  return failure(404, "no such endpoint");
}

Response Node::handleTxn(std::vector<Op> ops) {
  // Followers never take writes. Point the client to the leader instead.
  if (!cfg_.isLeader()) {
    Response r = failure(421, "writes go to the leader");
    r.body = "{\"error\":\"writes go to the leader\",\"leader\":" +
             quote(cfg_.leaderHost + ":" + to_string(cfg_.leaderPort)) + "}";
    return r;
  }
  std::string msg = trace_.newMessage();
  trace_.add({"recv", msg, "write", "client", 1, 0, 0, describe(ops)});
  TxnResult r = submit(std::move(ops), msg);
  const char* name = r.outcome == Outcome::Committed ? "committed" : r.outcome == Outcome::Aborted ? "aborted" : "pending";
  trace_.add({"send", msg + "r", "reply", "client", r.index, r.index, 0, name});
  int status = r.outcome == Outcome::Committed ? 200 : r.outcome == Outcome::Aborted ? 409 : 202;
  return {status, std::string("{\"status\":\"") + name + "\",\"index\":" + to_string(r.index) + "}", "application/json", {}};
}

Response Node::handleRead(const std::string& key) {
  std::string msg = trace_.newMessage();
  trace_.add({"recv", msg, "read", "client", 1, 0, 0, shorten("get " + key)});
  std::unique_lock lk(mu_);
  // Value and position come from the same moment, so the client can tell how fresh it is.
  uint64_t applied = commit_;
  bool ok = ready();
  auto v = store_.get(key);
  lk.unlock();
  trace_.add({"send", msg + "r", "value", "client", 1, 0, applied,
              !ok ? "still recovering" : v ? shorten(key + "=" + *v) : shorten(key + " not found")});
  if (!ok) return failure(503, kRecovering);
  return {v ? 200 : 404,
          "{\"key\":" + quote(key) + ",\"value\":" + (v ? quote(*v) : "null") + ",\"applied\":" + to_string(applied) + "}",
          "application/json", {}};
}

Response Node::statusJson() const {
  std::lock_guard lk(mu_);
  std::string out = "{\"id\":" + quote(cfg_.id) + ",\"role\":" + (cfg_.isLeader() ? "\"leader\"" : "\"follower\"") +
                    ",\"addr\":" + quote(self_) + ",\"last\":" + to_string(log_.size()) +
                    ",\"commit\":" + to_string(commit_) + ",\"ready\":" + (ready() ? "true" : "false") +
                    ",\"error\":" + quote(error_);
  if (cfg_.isLeader()) {
    out += ",\"quorum\":" + to_string((followers_.size() + 1) / 2 + 1) + ",\"followers\":[";
    bool comma = false;
    for (auto& [id, f] : followers_) {
      out += std::string(comma ? "," : "") + "{\"id\":" + quote(id) + ",\"addr\":" + quote(f.addr) +
             ",\"match\":" + to_string(f.match) + ",\"commit\":" + to_string(f.commit) +
             ",\"diverged\":" + (f.diverged ? "true" : "false") +
             ",\"seen_ms_ago\":" + (f.lastSeenMs ? to_string(nowMs() - f.lastSeenMs) : "null") + "}";
      comma = true;
    }
    out += "]";
  } else {
    out += ",\"leader\":" + quote(cfg_.leaderHost + ":" + to_string(cfg_.leaderPort)) +
           ",\"partitioned\":" + (partitioned_ ? "true" : "false") + ",\"delay_ms\":" + to_string(delayMs_);
  }
  return {200, out + "}", "application/json", {}};
}

Response Node::logJson(uint64_t from, uint64_t limit) const {
  std::lock_guard lk(mu_);
  std::string out = "{\"last\":" + to_string(log_.size()) + ",\"commit\":" + to_string(commit_) + ",\"entries\":[";
  for (uint64_t i = std::max<uint64_t>(from, 1), n = 0; i <= log_.size() && n < std::min<uint64_t>(limit, 1000); i++, n++) {
    const Record& r = log_[i - 1];
    out += (n ? ",{\"index\":" : "{\"index\":") + to_string(i) + ",\"status\":" +
           (i > commit_ ? "\"pending\"" : r.aborted ? "\"aborted\"" : "\"committed\"") + ",\"ops\":[";
    for (size_t k = 0; k < r.entry.ops.size(); k++) out += (k ? "," : "") + opJson(r.entry.ops[k]);
    out += "]}";
  }
  return {200, out + "]}", "application/json", {}};
}

}  // namespace kv
