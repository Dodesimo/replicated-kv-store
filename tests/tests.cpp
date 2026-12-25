// Unit and in-process cluster tests. No framework: TEST registers, CHECK throws.
#include <unistd.h>

#include <httplib/httplib.h>

#include <atomic>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <set>
#include <sstream>
#include <thread>

#include "json.h"
#include "log.h"
#include "node.h"
#include "store.h"
#include "trace.h"

using namespace kv;
namespace fs = std::filesystem;
using std::chrono::milliseconds;

static std::vector<std::pair<const char*, std::function<void()>>>& tests() {
  static std::vector<std::pair<const char*, std::function<void()>>> t;
  return t;
}
struct Reg {
  Reg(const char* n, std::function<void()> f) { tests().emplace_back(n, std::move(f)); }
};
#define CAT2(a, b) a##b
#define CAT(a, b) CAT2(a, b)
#define TEST(name) \
  static void CAT(t, __LINE__)(); \
  static Reg CAT(r, __LINE__)(name, CAT(t, __LINE__)); \
  static void CAT(t, __LINE__)()
#define CHECK(c) \
  do { if (!(c)) throw std::runtime_error("line " + std::to_string(__LINE__) + ": " #c); } while (0)

template <class F>
static bool throws(F f) {
  try { f(); } catch (const std::exception&) { return true; }
  return false;
}
template <class F>
static bool eventually(F f, int ms = 8000) {
  for (int i = 0; i < ms / 5; i++) {
    if (f()) return true;
    std::this_thread::sleep_for(milliseconds(5));
  }
  return f();
}

struct TempDir {
  fs::path path;
  TempDir() {
    static int n = 0;
    path = fs::temp_directory_path() / ("kvtest-" + std::to_string(getpid()) + "-" + std::to_string(n++));
    fs::create_directories(path);
  }
  ~TempDir() { fs::remove_all(path); }
  std::string operator/(const std::string& s) const { return (path / s).string(); }
};

static Op put(std::string k, std::string v) { return {OpType::Put, std::move(k), std::move(v)}; }
static Op del(std::string k) { return {OpType::Delete, std::move(k), ""}; }
static Op check(std::string k, std::string v) { return {OpType::Check, std::move(k), std::move(v)}; }
static Op checkAbsent(std::string k) { return {OpType::Check, std::move(k), "", true}; }

static std::string slurp(const std::string& p) {
  std::ifstream f(p, std::ios::binary);
  std::stringstream s;
  s << f.rdbuf();
  return s.str();
}
static void spit(const std::string& p, const std::string& d) { std::ofstream(p, std::ios::binary) << d; }

// Three chained frames, as they would be in a file.
static std::vector<std::string> frames(int n) {
  std::vector<std::string> out;
  uint32_t prev = 0;
  for (int i = 1; i <= n; i++) {
    Entry e{uint64_t(i), prev, 0, {put("k" + std::to_string(i), "v")}};
    out.push_back(encodeFrame(e));
    prev = e.crc;
  }
  return out;
}

// ---- log ----------------------------------------------------------------

TEST("crc32 matches the standard check value") { CHECK(crc32("123456789") == 0xCBF43926u); }

TEST("an entry survives encoding, including binary data") {
  Entry e{7, 42, 0, {put("a", std::string("\0\xff\n", 3)), del("b"), check("c", ""), checkAbsent("d")}};
  std::string f = encodeFrame(e);
  size_t pos = 0;
  Entry d;
  CHECK(decodeFrame(f, pos, d) == Decode::Ok);
  CHECK(pos == f.size() && d.index == 7 && d.prevCrc == 42 && d.crc == e.crc && d.ops == e.ops);
}

TEST("every flipped byte and every truncation of a frame is detected") {
  std::string f = frames(1)[0];
  for (size_t i = 0; i < f.size(); i++) {
    std::string bad = f;
    bad[i] ^= 0x40;
    size_t pos = 0;
    Entry d;
    CHECK(decodeFrame(bad, pos, d) != Decode::Ok && pos == 0);
    CHECK(decodeFrame(std::string_view(f).substr(0, i), pos, d) == Decode::Incomplete);
  }
}

TEST("wal: a record cut at any byte is dropped and the log stays usable") {
  auto f = frames(3);
  for (size_t cut = 0; cut < f[1].size(); cut++) {
    TempDir dir;
    spit(dir / "w", f[0] + f[1].substr(0, cut));
    {
      Wal w(dir / "w");
      CHECK(w.takeRecovered().size() == 1 && w.truncatedBytes() == cut);
      if (cut % 16 == 0) w.append(f[1]);
    }
    if (cut % 16 == 0) CHECK(Wal(dir / "w").takeRecovered().size() == 2);
  }
}

TEST("wal: damage before the end is refused, not cut off") {
  auto f = frames(3);
  std::string data = f[0] + f[1] + f[2];
  data[f[0].size() + 12] ^= 1;
  TempDir dir;
  spit(dir / "w", data);
  CHECK(throws([&] { Wal w(dir / "w"); }));
  CHECK(slurp(dir / "w") == data);
}

TEST("wal: a damaged length is not mistaken for a torn record") {
  auto f = frames(3);
  std::string good = f[0] + f[1] + f[2];
  auto refused = [&](const std::string& data) {
    TempDir dir;
    spit(dir / "w", data);
    return throws([&] { Wal w(dir / "w"); }) && slurp(dir / "w") == data;
  };
  // Every single-bit error in the first two records, length field included.
  for (size_t bit = 0; bit < (f[0].size() + f[1].size()) * 8; bit++) {
    std::string bad = good;
    bad[bit / 8] ^= char(1 << (bit % 8));
    CHECK(refused(bad));
  }
  // A length that reaches exactly to the end makes record 2 look like the last one.
  std::string bad = good;
  bad[f[0].size()] = char(f[1].size() + f[2].size() - 8);
  CHECK(refused(bad));
}

TEST("wal: missing record breaks the chain") {
  auto f = frames(3);
  TempDir dir;
  spit(dir / "w", f[0] + f[2]);
  CHECK(throws([&] { Wal w(dir / "w"); }));
}

TEST("wal: a second process cannot open the same log") {
  TempDir dir;
  Wal w(dir / "w");
  CHECK(throws([&] { Wal again(dir / "w"); }));
}

TEST("wal: waits for a previous owner that is shutting down") {
  TempDir dir;
  auto old = std::make_unique<Wal>(dir / "w");
  std::thread t([&] {
    std::this_thread::sleep_for(milliseconds(200));
    old.reset();
  });
  bool failed = throws([&] { Wal next(dir / "w", 5000); });
  t.join();
  CHECK(!failed);
}

// ---- state machine, JSON, HTTP helpers ----------------------------------

TEST("store: a transaction applies fully or not at all") {
  Store s;
  CHECK(s.apply({1, 0, 0, {put("a", "1"), put("b", "1")}}));
  CHECK(!s.apply({2, 0, 0, {put("a", "2"), del("b"), check("a", "9")}}));
  CHECK(s.get("a") == "1" && s.get("b") == "1");
  CHECK(!s.apply({3, 0, 0, {checkAbsent("a"), put("c", "1")}}));
  CHECK(!s.get("c"));
  // Checks see the state before the transaction.
  CHECK(s.apply({4, 0, 0, {put("a", "2"), check("a", "1"), del("b"), checkAbsent("z")}}));
  CHECK(s.get("a") == "2" && !s.get("b"));
}

TEST("json: text that is not UTF-8 is detected, and never throws on output") {
  CHECK(validUtf8("é😀") && validUtf8("") && !validUtf8("\xff") && !validUtf8("\xc3"));
  CHECK(toText(Json("a\xff")) == "\"a\xef\xbf\xbd\"");
}

TEST("numbers: only plain decimal digits are accepted") {
  CHECK(parseNumber("0") == 0 && parseNumber("18446744073709551615") == UINT64_MAX);
  for (const char* bad : {"", "-1", "+1", " 1", "1 ", "1x", "0x10", "18446744073709551616"})
    CHECK(throws([&] { parseNumber(bad); }));
}

TEST("trace: a stamp never falls behind one seen from another node") {
  Trace t;
  uint64_t ahead = t.add({"note"}) + 60'000'000;  // the other clock runs a minute fast
  CHECK(t.add({"recv"}, ahead) == ahead + 1);
  CHECK(t.add({"note"}) == ahead + 2);
}

TEST("leader: a single node commits, and recovers after a restart") {
  TempDir dir;
  Config c;
  c.id = "leader";
  c.dataDir = dir / "leader";
  for (uint64_t run = 1; run <= 2; run++) {
    Node n(c);
    n.start();
    CHECK(n.submit({put("k" + std::to_string(run), "v")}).index == run);
    CHECK(n.snapshot().size() == run);
  }
}

// ---- cluster ------------------------------------------------------------

// Sends one request with the target exactly as written (already percent-encoded).
struct Http {
  httplib::Client cli;
  Http(const std::string& host, int port) : cli(host, port) {
    cli.set_path_encode(false);
    cli.set_keep_alive(true);
  }
  httplib::Response request(const std::string& method, const std::string& target, const std::string& body = "",
                            const httplib::Headers& headers = {}) {
    httplib::Result r = method == "GET"      ? cli.Get(target, headers)
                        : method == "POST"   ? cli.Post(target, headers, body, "application/json")
                        : method == "PUT"    ? cli.Put(target, headers, body, "text/plain")
                        : method == "DELETE" ? cli.Delete(target, headers)
                                             : throw std::logic_error("method " + method);
    if (!r) throw std::runtime_error(method + " " + target + ": " + httplib::to_string(r.error()));
    return *r;
  }
};

struct Cluster {
  TempDir dir;
  std::unique_ptr<Node> leader;
  std::map<std::string, std::unique_ptr<Node>> followers;
  int port = 0;
  int commitTimeoutMs = 8000;

  explicit Cluster(int nFollowers = 2, bool startFollowers = true) {
    for (int i = 1; i <= nFollowers; i++) followers["f" + std::to_string(i)];
    startLeader();
    if (startFollowers)
      for (auto& [id, n] : followers) startFollower(id);
  }
  void startLeader() {
    Config c;
    c.id = "leader";
    c.dataDir = dir / "leader";
    c.port = port;
    c.pollMs = 300;
    c.commitTimeoutMs = commitTimeoutMs;
    for (auto& [id, n] : followers) c.followers.push_back(id);
    leader = std::make_unique<Node>(c);
    leader->start();
    port = leader->port();
  }
  void restartLeader(int timeoutMs) {
    leader.reset();
    commitTimeoutMs = timeoutMs;
    startLeader();
  }
  void startFollower(const std::string& id) {
    Config c;
    c.id = id;
    c.dataDir = dir / id;
    c.leaderHost = "127.0.0.1";
    c.leaderPort = port;
    c.pollMs = 300;
    followers[id] = std::make_unique<Node>(c);
    followers[id]->start();
  }
  bool converged() {
    return eventually([&] {
      for (auto& [id, f] : followers)
        if (f && (f->commitIndex() != leader->lastIndex() || f->snapshot() != leader->snapshot())) return false;
      return leader->commitIndex() == leader->lastIndex();
    });
  }
};

TEST("cluster: a write reaches every replica") {
  Cluster c;
  auto r = c.leader->submit({put("a", "1"), put("b", "2")});
  CHECK(r.outcome == Outcome::Committed && r.index == 1);
  CHECK(c.leader->get("a") == "1");
  CHECK(c.converged());
  CHECK(c.followers["f2"]->get("b") == "2");
}

TEST("cluster: aborted transactions abort on every replica") {
  Cluster c;
  c.leader->submit({put("a", "1")});
  CHECK(c.leader->submit({put("a", "2"), put("b", "2"), check("a", "7")}).outcome == Outcome::Aborted);
  CHECK(c.converged());
  for (auto& [id, f] : c.followers) CHECK(f->get("a") == "1" && !f->get("b"));
}

TEST("cluster: commits with one follower down, which catches up later") {
  Cluster c;
  c.followers["f2"].reset();
  for (int i = 0; i < 20; i++) CHECK(c.leader->submit({put("k" + std::to_string(i), "v")}).outcome == Outcome::Committed);
  c.startFollower("f2");
  CHECK(c.converged());
  CHECK(c.followers["f2"]->snapshot().size() == 20);
}

TEST("cluster: without a quorum a write stays pending and invisible, then commits") {
  Cluster c;
  c.leader->submit({put("a", "old")});
  CHECK(c.converged());
  c.restartLeader(300);
  CHECK(eventually([&] { return c.leader->get("a") == "old"; }));
  for (auto& [id, f] : c.followers) f->setPartitioned(true);
  auto r = c.leader->submit({put("a", "new")});
  CHECK(r.outcome == Outcome::Pending && r.index == 2);
  CHECK(c.leader->get("a") == "old");
  c.followers["f1"]->setPartitioned(false);
  CHECK(eventually([&] { return c.leader->get("a") == "new"; }));
  c.followers["f2"]->setPartitioned(false);
  CHECK(c.converged());
}

TEST("cluster: five replicas need three on disk") {
  Cluster c(4, false);
  c.restartLeader(300);
  c.startFollower("f1");
  CHECK(c.leader->submit({put("a", "1")}).outcome == Outcome::Pending);
  c.startFollower("f2");
  CHECK(eventually([&] { return c.leader->commitIndex() == 1; }));
}

TEST("cluster: everything survives a restart of all nodes") {
  Cluster c;
  for (int i = 0; i < 10; i++) c.leader->submit({put("k" + std::to_string(i), std::to_string(i))});
  for (auto& [id, f] : c.followers) f.reset();
  c.restartLeader(8000);
  // No follower has confirmed the log yet, so the leader must not guess.
  Http http("127.0.0.1", c.port);
  CHECK(http.request("GET", "/kv/k3").status == 503);
  CHECK(http.request("GET", "/kv").status == 503);
  c.startFollower("f1");
  CHECK(eventually([&] { return c.leader->get("k3") == "3"; }));
  CHECK(http.request("GET", "/kv/k3").status == 200);
  c.startFollower("f2");
  CHECK(c.converged());
  CHECK(c.leader->submit({put("x", "y")}).index == 11);
}

TEST("cluster: a follower with a different history is refused") {
  Cluster c(2, false);
  fs::create_directories(c.dir / "f1");
  Entry e{1, 0, 0, {put("alien", "1")}};
  { Wal(c.dir / "f1/log.wal").append(encodeFrame(e)); }
  c.startFollower("f1");
  c.startFollower("f2");
  c.leader->submit({put("a", "1")});
  CHECK(eventually([&] { return c.followers["f1"]->error().find("does not match") != std::string::npos; }));
  CHECK(!c.followers["f1"]->get("alien") && !c.followers["f1"]->get("a"));
}

TEST("cluster: concurrent increments with check-and-put lose nothing") {
  Cluster c;
  c.leader->submit({put("n", "0")});
  std::vector<std::thread> ts;
  std::atomic<int> aborted{0};
  for (int t = 0; t < 4; t++)
    ts.emplace_back([&] {
      for (int done = 0; done < 10;) {
        std::string v = *c.leader->get("n");
        auto r = c.leader->submit({check("n", v), put("n", std::to_string(std::stoi(v) + 1))});
        if (r.outcome == Outcome::Committed) done++;
        else aborted++;
      }
    });
  for (auto& t : ts) t.join();
  CHECK(c.leader->get("n") == "40");
  CHECK(c.converged());
}

TEST("cluster: readers on every replica never see half a transaction") {
  Cluster c;
  std::atomic<bool> stop{false}, torn{false};
  std::vector<std::thread> readers;
  auto watch = [&](Node* n) {
    while (!stop) {
      auto s = n->snapshot();
      if (s.count("a") != s.count("b") || (s.count("a") && s["a"] != s["b"])) torn = true;
    }
  };
  readers.emplace_back(watch, c.leader.get());
  for (auto& [id, f] : c.followers) readers.emplace_back(watch, f.get());
  for (int i = 0; i < 60; i++) c.leader->submit({put("a", std::to_string(i)), put("b", std::to_string(i))});
  stop = true;
  for (auto& t : readers) t.join();
  CHECK(!torn);
}

TEST("trace: every receive is stamped after its send, and replication is recorded") {
  Cluster c;
  Http http("127.0.0.1", c.port);
  CHECK(http.request("PUT", "/kv/a", "1").status == 200);
  CHECK(c.converged());
  std::map<std::string, uint64_t> sent;
  std::vector<Json> events;
  auto collect = [&](Node& n) {
    Json all = Json::parse(n.trace().json(0));
    for (const Json& e : all["events"]) {
      if (e["kind"] == "send") sent[e["msg"]] = e["time"];
      events.push_back(e);
    }
  };
  collect(*c.leader);
  for (auto& [id, f] : c.followers) collect(*f);
  std::set<std::string> receivedEntries;
  for (Json& e : events) {
    if (e["kind"] != "recv" || e["peer"] == "client") continue;
    auto it = sent.find(e["msg"]);
    if (it == sent.end()) continue;  // sent after that node's trace was collected
    CHECK(it->second < e["time"].get<uint64_t>());
    if (e["type"] == "entries" && e["last"] == 1) receivedEntries.insert(e["msg"]);
  }
  CHECK(receivedEntries.size() >= 2);
}

TEST("http api: transactions, errors and routing") {
  Cluster c(1);
  Http l("127.0.0.1", c.port), f("127.0.0.1", c.followers["f1"]->port());
  auto r = l.request("POST", "/txn", R"({"ops":[{"op":"put","key":"a b/c","value":"é"},{"op":"check","key":"q","value":null}]})");
  CHECK(r.status == 200 && Json::parse(r.body)["index"] == 1);
  r = l.request("GET", "/kv/a%20b%2Fc");
  CHECK(r.status == 200 && Json::parse(r.body)["value"] == "é");
  CHECK(l.request("GET", "/kv/none").status == 404);
  CHECK(l.request("DELETE", "/kv/a%20b%2Fc").status == 200);
  CHECK(l.request("GET", "/kv/a%20b%2Fc").status == 404);
  for (const char* bad : {"", "{}", R"({"ops":[]})", R"({"ops":[{"op":"put","key":""}]})", R"({"ops":[{"op":"put","key":"a"}]})",
                          R"({"ops":[{"op":"nope","key":"a","value":"b"}]})", R"({"ops":[{"op":"put","key":"a","value":1}]})", "[]", "5", "{", R"({"ops":{}})", R"({"ops":[1]})",
                          R"({"ops":[{"op":5,"key":"a","value":"b"}]})", R"({"ops":[{"op":"put","key":"a","value":"\ud800"}]})",
                          R"({"ops":[1e999]})", "{\"ops\":[{\"op\":\"delete\",\"key\":\"\xff\"}]}"})
    CHECK(l.request("POST", "/txn", bad).status == 400);
  CHECK(l.request("POST", "/txn", std::string(1000000, '[')).status == 400);
  CHECK(l.request("PUT", "/kv/%ff", "1").status == 400);
  CHECK(l.request("PUT", "/kv/a", "\xff").status == 400);
  CHECK(l.request("GET", "/replicate?follower=%ff&from=1").status == 403);
  CHECK(f.request("PUT", "/kv/a", "1").status == 421);
  CHECK(l.request("GET", "/replicate?follower=stranger&from=1").status == 403);
  CHECK(l.request("GET", "/replicate?follower=f1&from=x").status == 400);
  CHECK(c.leader->lastIndex() == 2);
}

TEST("http api: other web sites cannot write") {
  Cluster c(1);
  Http l("127.0.0.1", c.port);
  CHECK(l.request("PUT", "/kv/a", "1", {{"Origin", "https://evil.example"}}).status == 403);
  CHECK(l.request("PUT", "/kv/a", "1", {{"Origin", "http://127.0.0.1.evil.example:80"}}).status == 403);
  CHECK(l.request("PUT", "/kv/a", "1", {{"Origin", "null"}}).status == 403);
  CHECK(c.leader->lastIndex() == 0);
  CHECK(l.request("PUT", "/kv/a", "1", {{"Origin", "http://localhost:9000"}}).status == 200);
}

int main(int argc, char** argv) {
  int failed = 0, ran = 0;
  for (auto& [name, fn] : tests()) {
    if (argc > 1 && std::string(name).find(argv[1]) == std::string::npos) continue;
    ran++;
    try {
      fn();
      std::printf("ok    %s\n", name);
    } catch (const std::exception& e) {
      failed++;
      std::printf("FAIL  %s\n      %s\n", name, e.what());
    }
    std::fflush(stdout);
  }
  std::printf("%d of %d tests passed\n", ran - failed, ran);
  return failed ? 1 : 0;
}
