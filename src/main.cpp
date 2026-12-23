#include <signal.h>

#include <cstdio>
#include <sstream>
#include <stdexcept>

#include "node.h"

static const char* kUsage =
    "usage: kvnode --id NAME --data DIR [--host IP] [--port N] [--advertise HOST:PORT]\n"
    "  leader:   --followers NAME,NAME,...\n"
    "  follower: --leader HOST:PORT\n";

int main(int argc, char** argv) {
  kv::Config cfg;
  cfg.port = 7100;
  cfg.lockWaitMs = 5000;
  bool follower = false;
  try {
    for (int i = 1; i < argc; i++) {
      std::string flag = argv[i];
      if (++i >= argc) throw std::invalid_argument("missing value for " + flag);
      std::string v = argv[i];
      if (flag == "--id") cfg.id = v;
      else if (flag == "--data") cfg.dataDir = v;
      else if (flag == "--host") cfg.host = v;
      else if (flag == "--port") cfg.port = int(kv::parseNumber(v));
      else if (flag == "--advertise") cfg.advertise = v;
      else if (flag == "--followers") {
        std::stringstream ss(v);
        for (std::string id; std::getline(ss, id, ',');)
          if (!id.empty()) cfg.followers.push_back(id);
      } else if (flag == "--leader") {
        size_t colon = v.rfind(':');
        if (colon == std::string::npos || colon == 0) throw std::invalid_argument("--leader needs HOST:PORT");
        cfg.leaderHost = v.substr(0, colon);
        cfg.leaderPort = int(kv::parseNumber(v.substr(colon + 1)));
        follower = true;
      } else throw std::invalid_argument("unknown flag " + flag);
    }
    if (cfg.id.empty() || cfg.dataDir.empty()) throw std::invalid_argument("--id and --data are required");
    if (follower && !cfg.followers.empty()) throw std::invalid_argument("--leader and --followers exclude each other");
    if (cfg.port > 65535 || cfg.leaderPort > 65535) throw std::invalid_argument("port out of range");
  } catch (const std::invalid_argument& e) {
    std::fprintf(stderr, "%s\n%s", e.what(), kUsage);
    return 2;
  }

  // Blocked before any thread starts, so only sigwait() below sees them.
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGINT);
  sigaddset(&set, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &set, nullptr);
  try {
    // Everything runs on background threads. This one just waits for Ctrl-C.
    kv::Node node(cfg);
    node.start();
    std::printf("[%s] %s on http://%s:%d, %llu log entries\n", cfg.id.c_str(), follower ? "follower" : "leader",
                cfg.host.c_str(), node.port(), (unsigned long long)node.lastIndex());
    std::fflush(stdout);
    int sig;
    sigwait(&set, &sig);
    node.stop();
  } catch (const std::exception& e) {
    std::fprintf(stderr, "[%s] %s\n", cfg.id.c_str(), e.what());
    return 1;
  }
}
