// Small blocking HTTP/1.1 server and keep-alive client over POSIX sockets.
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

// One persistent connection. request() may be used by one thread at a time;
// abort() may be called from any thread to break a request in progress.
class HttpClient {
 public:
  HttpClient(std::string host, int port, int timeoutMs = 30000)
      : host_(std::move(host)), port_(port), timeoutMs_(timeoutMs) {}
  ~HttpClient() { close(); }
  void connect();  // no-op if connected; throws std::runtime_error
  Response request(const std::string& method, const std::string& target, const std::string& body = "",
                   const Headers& headers = {});
  void abort();
  void close();

 private:
  std::string host_;
  int port_;
  int timeoutMs_;
  std::mutex mu_;  // guards fd_ against abort()
  int fd_ = -1;
  std::string buf_;
};

}  // namespace kv
