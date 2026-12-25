#include "node.h"

#include <httplib/httplib.h>

#include <algorithm>
#include <charconv>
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

Response reply(int status, const std::string& body, const char* type) {
  Response r;
  r.status = status;
  r.set_content(body, type);
  return r;
}

Response reply(int status, const Json& body) { return reply(status, toText(body), "application/json"); }

Response failure(int status, const std::string& why) { return reply(status, {{"error", why}}); }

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

Json opJson(const Op& op) {
  const char* name = op.type == OpType::Put ? "put" : op.type == OpType::Delete ? "delete" : "check";
  Json j = {{"op", name}, {"key", op.key}};
  if (op.type != OpType::Delete) j["value"] = op.absent ? Json(nullptr) : Json(op.value);
  return j;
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

std::string param(const Request& req, const std::string& name) { return req.get_param_value(name); }

uint64_t number(const Request& req, const std::string& name, uint64_t fallback) {
  return req.has_param(name) ? parseNumber(req.get_param_value(name)) : fallback;
}

// The text of an exception, made safe to put inside a JSON string by hand.
std::string printable(std::string s) {
  std::replace_if(s.begin(), s.end(), [](unsigned char c) { return c < 32 || c > 126 || c == '"' || c == '\\'; }, '?');
  return s;
}

constexpr size_t kMaxRequestBody = 4u << 20;

const char kUi[] =
#include "ui.inc"
    ;

}  // namespace

uint64_t parseNumber(const std::string& s) {
  uint64_t v = 0;
  auto [end, err] = std::from_chars(s.data(), s.data() + s.size(), v);
  if (err != std::errc() || end != s.data() + s.size() || s.empty())
    throw std::invalid_argument("not a number: '" + s + "'");
  return v;
}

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

Node::~Node() { stop(); }

void Node::start() {
  server_ = std::make_unique<httplib::Server>();
  server_->set_payload_max_length(kMaxRequestBody);
  // One handler for every method and path; route() does the dispatching.
  auto handler = [this](const Request& req, Response& res) {
    try {
      res = handle(req);
    } catch (const std::invalid_argument& e) {  // bad input, such as a query number that isn't one
      res = reply(400, "{\"error\":\"" + printable(e.what()) + "\"}", "application/json");
    }
  };
  server_->Get(".*", handler).Post(".*", handler).Put(".*", handler).Delete(".*", handler).Options(".*", handler);
  bool bound = cfg_.port == 0 ? (port_ = server_->bind_to_any_port(cfg_.host)) > 0
                              : server_->bind_to_port(cfg_.host, port_ = cfg_.port);
  if (!bound) {
    server_.reset();
    throw std::runtime_error("cannot listen on " + cfg_.host + ":" + to_string(cfg_.port));
  }
  listener_ = std::thread([this] { server_->listen_after_bind(); });
  server_->wait_until_ready();
  std::lock_guard lk(mu_);
  self_ = cfg_.advertise.empty() ? cfg_.host + ":" + to_string(port_) : cfg_.advertise;
  started_ = true;
  if (cfg_.isLeader()) {
    advanceCommit();
    worker_ = std::thread([this] { writerLoop(); });
  } else {
    client_ = std::make_unique<httplib::Client>(cfg_.leaderHost, cfg_.leaderPort);
    client_->set_keep_alive(true);
    client_->set_connection_timeout(milliseconds(5000));
    // The leader holds an idle request for up to pollMs, so allow for that.
    client_->set_read_timeout(milliseconds(cfg_.pollMs + 5000));
    client_->set_write_timeout(milliseconds(5000));
    worker_ = std::thread([this] {
      followLoop();
      workerDone_ = true;
    });
  }
}

void Node::stop() {
  {
    std::lock_guard lk(mu_);
    if (!started_) return;
    started_ = false;
    stopping_ = true;
  }
  cv_.notify_all();
  // The follower is probably parked in a long poll, so cut that short. A
  // request that was just about to start when we stopped it would still go
  // out, so keep stopping until the thread has noticed.
  while (client_ && !workerDone_) {
    client_->stop();
    std::this_thread::sleep_for(milliseconds(10));
  }
  worker_.join();
  // Handlers that wait (long polls, clients waiting for a quorum) see
  // stopping_ and return, so the server's threads can finish.
  server_->stop();
  listener_.join();
  server_.reset();
  client_.reset();
  workerDone_ = false;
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
  std::string id = param(req, "follower"), msg = param(req, "msg");
  uint64_t from = number(req, "from", 0), known = number(req, "commit", 0), crc = number(req, "crc", 0);
  std::unique_lock lk(mu_);
  auto it = followers_.find(id);
  if (it == followers_.end()) return failure(403, "unknown follower " + id);
  if (from == 0) return failure(400, "from must be at least 1");
  Follower& f = it->second;
  f.addr = param(req, "addr");
  f.lastSeenMs = nowMs();
  // The crcs form a chain, so equal crcs at one index mean equal logs up to it.
  f.diverged = from - 1 > log_.size() || (from > 1 && log_[from - 2].entry.crc != crc);
  if (f.diverged) {
    f.match = 0;
    return failure(409, "log of " + id + " does not match the leader's");
  }
  trace_.add({"recv", msg, "fetch", id, from, from - 1, known, ""}, number(req, "time", 0));
  // Asking for `from` means everything before it is safely on that follower's disk.
  f.match = from - 1;
  f.commit = known;
  advanceCommit();

  // Long poll: answer when there is something new to say.
  cv_.wait_for(lk, milliseconds(cfg_.pollMs),
               [&] { return stopping_ || log_.size() >= from || commit_ > known; });
  if (stopping_) return failure(503, "shutting down");
  // Send as much as fits, but always at least one entry.
  std::string body;
  uint64_t next = from;
  while (next <= log_.size() && (next == from || body.size() + log_[next - 1].frame.size() <= kMaxBatch))
    body += log_[next++ - 1].frame;
  f.lastSeenMs = nowMs();
  uint64_t time = trace_.add({"send", msg + "r", "entries", id, from, next - 1, commit_,
                              next == from && commit_ == known ? "idle" : ""});
  Response res = reply(200, body, "application/octet-stream");
  res.set_header("X-Commit", to_string(commit_));
  res.set_header("X-Time", to_string(time));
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
      followOnce();
    } catch (const std::exception& e) {
      client_->stop();  // start over on a fresh connection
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

void Node::followOnce() {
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
  httplib::Params params{{"follower", cfg_.id}, {"addr", self},          {"from", to_string(from)},
                         {"crc", to_string(crc)}, {"commit", to_string(known)}, {"msg", msg},
                         {"time", to_string(time)}};
  httplib::Result result = client_->Get("/replicate", params, httplib::Headers{});
  if (!result) {
    throw std::runtime_error("cannot reach the leader at " + cfg_.leaderHost + ":" + to_string(cfg_.leaderPort) +
                             ": " + httplib::to_string(result.error()));
  }
  const Response& res = *result;
  if (res.status != 200) {
    throw std::runtime_error(Json::parse(res.body).value("error", "leader answered " + to_string(res.status)));
  }
  {
    std::unique_lock lk(mu_);
    if (delayMs_) cv_.wait_for(lk, milliseconds(delayMs_), [&] { return stopping_ || partitioned_; });
    if (stopping_ || partitioned_) {  // the answer is lost
      client_->stop();
      return;
    }
  }

  uint64_t leaderCommit = parseNumber(res.get_header_value("X-Commit"));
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
             parseNumber(res.get_header_value("X-Time")));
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
  if (on && client_) client_->stop();
  cv_.notify_all();
}

void Node::setDelay(int ms) {
  std::lock_guard lk(mu_);
  delayMs_ = ms;
}

// ---- HTTP API -----------------------------------------------------------

Response Node::handle(const Request& req) {
  std::string origin = req.get_header_value("Origin");
  // No Origin means curl or another node, not a web page.
  if (origin.empty()) return route(req);
  if (!originAllowed(origin, req.get_header_value("Host"))) return failure(403, "origin not allowed");
  Response res;
  if (req.method == "OPTIONS") res.status = 204;
  else res = route(req);
  res.set_header("Access-Control-Allow-Origin", origin);
  res.set_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE");
  res.set_header("Access-Control-Allow-Headers", "Content-Type");
  res.set_header("Vary", "Origin");
  return res;
}

Response Node::route(const Request& req) {
  const std::string &m = req.method, &path = req.path;
  if (m == "GET" && path == "/") {
    Response res = reply(200, kUi, "text/html; charset=utf-8");
    res.set_header("Cache-Control", "no-store");
    return res;
  }
  if (m == "GET" && path == "/status") return statusJson();
  if (m == "GET" && path == "/trace") return reply(200, trace_.json(number(req, "since", 0)), "application/json");
  if (m == "GET" && path == "/log") return logJson(number(req, "from", 1), number(req, "limit", 100));
  if (m == "GET" && path == "/replicate") return handleReplicate(req);
  if (m == "POST" && path == "/txn") return handleTxn(parseTxn(req.body));
  if (m == "GET" && path == "/kv") {
    uint64_t limit = number(req, "limit", 1000);
    std::lock_guard lk(mu_);
    if (!ready()) return failure(503, kRecovering);
    Json data = Json::object();
    for (auto& [k, v] : store_.data()) {
      if (limit-- == 0) break;
      data[k] = v;
    }
    return reply(200, {{"applied", commit_}, {"total", store_.data().size()}, {"data", std::move(data)}});
  }
  if (path.rfind("/kv/", 0) == 0 && path.size() > 4) {
    std::string key = path.substr(4);  // httplib has already decoded the path
    if (!validUtf8(key) || !validUtf8(req.body)) return failure(400, "keys and values must be UTF-8");
    if (m == "GET") return handleRead(key);
    if (m == "PUT") return handleTxn({{OpType::Put, key, req.body}});
    if (m == "DELETE") return handleTxn({{OpType::Delete, key, ""}});
  }
  if (m == "POST" && (path == "/admin/partition" || path == "/admin/delay")) {
    if (cfg_.isLeader()) return failure(400, "faults can only be injected on followers");
    if (path == "/admin/partition") setPartitioned(number(req, "on", 1) != 0);
    else setDelay(int(std::min<uint64_t>(number(req, "ms", 0), 10000)));
    return statusJson();
  }
  return failure(404, "no such endpoint");
}

Response Node::handleTxn(std::vector<Op> ops) {
  // Followers never take writes. Point the client to the leader instead.
  if (!cfg_.isLeader()) {
    return reply(421, {{"error", "writes go to the leader"}, {"leader", cfg_.leaderHost + ":" + to_string(cfg_.leaderPort)}});
  }
  std::string msg = trace_.newMessage();
  trace_.add({"recv", msg, "write", "client", 1, 0, 0, describe(ops)});
  TxnResult r = submit(std::move(ops), msg);
  const char* name = r.outcome == Outcome::Committed ? "committed" : r.outcome == Outcome::Aborted ? "aborted" : "pending";
  trace_.add({"send", msg + "r", "reply", "client", r.index, r.index, 0, name});
  int status = r.outcome == Outcome::Committed ? 200 : r.outcome == Outcome::Aborted ? 409 : 202;
  return reply(status, {{"status", name}, {"index", r.index}});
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
  return reply(v ? 200 : 404, {{"key", key}, {"value", v ? Json(*v) : Json(nullptr)}, {"applied", applied}});
}

Response Node::statusJson() const {
  std::lock_guard lk(mu_);
  Json j = {{"id", cfg_.id},      {"role", cfg_.isLeader() ? "leader" : "follower"},
            {"addr", self_},      {"last", log_.size()},
            {"commit", commit_},  {"ready", ready()},
            {"error", error_}};
  if (cfg_.isLeader()) {
    j["quorum"] = (followers_.size() + 1) / 2 + 1;
    j["followers"] = Json::array();
    for (auto& [id, f] : followers_)
      j["followers"].push_back({{"id", id},
                                {"addr", f.addr},
                                {"match", f.match},
                                {"commit", f.commit},
                                {"diverged", f.diverged},
                                {"seen_ms_ago", f.lastSeenMs ? Json(nowMs() - f.lastSeenMs) : Json(nullptr)}});
  } else {
    j["leader"] = cfg_.leaderHost + ":" + to_string(cfg_.leaderPort);
    j["partitioned"] = partitioned_;
    j["delay_ms"] = delayMs_;
  }
  return reply(200, j);
}

Response Node::logJson(uint64_t from, uint64_t limit) const {
  std::lock_guard lk(mu_);
  Json entries = Json::array();
  for (uint64_t i = std::max<uint64_t>(from, 1); i <= log_.size() && entries.size() < std::min<uint64_t>(limit, 1000); i++) {
    const Record& r = log_[i - 1];
    Json ops = Json::array();
    for (const Op& op : r.entry.ops) ops.push_back(opJson(op));
    const char* status = i > commit_ ? "pending" : r.aborted ? "aborted" : "committed";
    entries.push_back({{"index", i}, {"status", status}, {"ops", std::move(ops)}});
  }
  return reply(200, {{"last", log_.size()}, {"commit", commit_}, {"entries", std::move(entries)}});
}

}  // namespace kv
