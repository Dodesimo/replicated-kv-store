// Small blocking HTTP/1.1 server over POSIX sockets.
#pragma once
#include <atomic>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

namespace kv {

using Headers = std::map<std::string, std::string>;  // names in lower case

struct Request {
  std::string method;
  std::string path;  // still percent-encoded
  std::map<std::string, std::string> query;
  Headers headers;
  std::string body;
  std::string param(const std::string& name, const std::string& fallback = "") const;
  uint64_t number(const std::string& name, uint64_t fallback) const;  // throws std::invalid_argument
};

struct Response {
  int status = 200;
  std::string body;
  std::string type = "application/json";
  Headers headers;
};

std::string urlDecode(std::string_view s);
std::string urlEncode(std::string_view s);
uint64_t parseNumber(const std::string& s);  // throws std::invalid_argument

class HttpServer {
 public:
  using Handler = std::function<Response(const Request&)>;
  ~HttpServer() { stop(); }
  // port 0 picks a free port. Returns the port in use.
  int start(const std::string& host, int port, Handler handler);
  // Closes every connection and joins every thread. Handlers that block must
  // have been told to return first.
  void stop();

 private:
  struct Conn {
    int fd = -1;
    std::atomic<bool> done{false};
    std::thread thread;
  };
  void acceptLoop();
  void serve(int fd);
  void reap(bool all);

  Handler handler_;
  int listenFd_ = -1;
  std::atomic<bool> stopping_{false};
  std::thread acceptor_;
  std::mutex mu_;
  std::list<std::unique_ptr<Conn>> conns_;
};

}  // namespace kv
