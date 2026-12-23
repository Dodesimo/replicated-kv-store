// Unit and in-process cluster tests. No framework: TEST registers, CHECK throws.
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <set>
#include <sstream>
#include <thread>

#include "http.h"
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

TEST("json: parses and quotes") {
  Json j = Json::parse(R"( {"a":[1,true,null,"x\n\u00e9\ud83d\ude00"]} )");
  CHECK(j.find("a")->items.size() == 4);
  CHECK(j.find("a")->items[3].str == "x\n\xc3\xa9\xf0\x9f\x98\x80");
  std::string odd = "\"\\\n\x01é";
  CHECK(Json::parse(quote(odd)).str == odd);
  for (const char* bad : {"", "{", "[1,]", "{\"a\"}", "\"\\ud800\"", "1 2", "\"\xff\"", "nul", "\"\n\""})
    CHECK(throws([&] { Json::parse(bad); }));
  CHECK(throws([&] { Json::parse(std::string(100000, '[')); }));
}

TEST("url encoding round-trips every byte") {
  std::string all;
  for (int i = 0; i < 256; i++) all += char(i);
  CHECK(urlDecode(urlEncode(all)) == all);
  CHECK(throws([] { urlDecode("%4"); }));
  CHECK(throws([] { urlDecode("%zz"); }));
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
