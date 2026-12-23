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

#include "log.h"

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

// ---- log ----------------------------------------------------------------

TEST("crc32 matches the standard check value") { CHECK(crc32("123456789") == 0xCBF43926u); }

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
