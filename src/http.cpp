#include "http.h"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <stdexcept>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

namespace kv {
namespace {

constexpr size_t kMaxHead = 64u << 10;
constexpr size_t kMaxRequestBody = 4u << 20;
constexpr size_t kMaxResponseBody = 64u << 20;
constexpr size_t kMaxConns = 256;

// No batching delay, no SIGPIPE when the other side hangs up, no waiting forever.
void tune(int fd, int timeoutMs) {
  int on = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
#ifdef SO_NOSIGPIPE
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof on);
#endif
  timeval tv{timeoutMs / 1000, (timeoutMs % 1000) * 1000};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

bool sendAll(int fd, std::string_view s) {
  while (!s.empty()) {
    ssize_t n = send(fd, s.data(), s.size(), MSG_NOSIGNAL);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return false;
    s.remove_prefix(size_t(n));
  }
  return true;
}

bool recvSome(int fd, std::string& buf) {
  char tmp[16384];
  ssize_t n;
  do n = recv(fd, tmp, sizeof tmp, 0);
  while (n < 0 && errno == EINTR);
  if (n <= 0) return false;
  buf.append(tmp, size_t(n));
  return true;
}

std::string lower(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::tolower(c); });
  return s;
}

enum class Read { Ok, Closed, Malformed, TooLarge };

// Reads one message from fd, keeping surplus bytes in buf.
Read readMessage(int fd, std::string& buf, std::string& startLine, Headers& headers, std::string& body,
                 size_t maxBody) {
  size_t end;
  while ((end = buf.find("\r\n\r\n")) == std::string::npos) {
    if (buf.size() > kMaxHead) return Read::TooLarge;
    if (!recvSome(fd, buf)) return Read::Closed;
  }
  std::string head = buf.substr(0, end + 2);
  size_t p = head.find("\r\n");
  startLine = head.substr(0, p);
  for (p += 2; p < head.size();) {
    size_t eol = head.find("\r\n", p), colon = head.find(':', p);
    if (colon == std::string::npos || colon > eol) return Read::Malformed;
    std::string name = lower(head.substr(p, colon - p)), value = head.substr(colon + 1, eol - colon - 1);
    value.erase(0, value.find_first_not_of(" \t"));
    value.erase(value.find_last_not_of(" \t") + 1);
    if (!headers.emplace(name, value).second && name == "content-length") return Read::Malformed;
    p = eol + 2;
  }
  if (headers.count("transfer-encoding")) return Read::Malformed;  // not supported
  size_t len = 0;
  if (auto it = headers.find("content-length"); it != headers.end()) {
    try {
      len = parseNumber(it->second);
    } catch (const std::invalid_argument&) {
      return Read::Malformed;
    }
  }
  // Check the size before reading, not after we've already buffered it.
  if (len > maxBody) return Read::TooLarge;
  buf.erase(0, end + 4);
  while (buf.size() < len)
    if (!recvSome(fd, buf)) return Read::Closed;
  body = buf.substr(0, len);
  buf.erase(0, len);
  return Read::Ok;
}

const char* reason(int status) {
  switch (status) {
    case 200: return "OK";
    case 202: return "Accepted";
    case 204: return "No Content";
    case 400: return "Bad Request";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 409: return "Conflict";
    case 413: return "Payload Too Large";
    case 421: return "Misdirected Request";
    case 503: return "Service Unavailable";
    default: return "Error";
  }
}

bool sendResponse(int fd, const Response& r, bool keep) {
  std::string out = "HTTP/1.1 " + std::to_string(r.status) + " " + reason(r.status) +
                    "\r\nContent-Type: " + r.type + "\r\nContent-Length: " + std::to_string(r.body.size()) +
                    "\r\nConnection: " + (keep ? "keep-alive" : "close") + "\r\n";
  for (auto& [k, v] : r.headers) out += k + ": " + v + "\r\n";
  return sendAll(fd, out + "\r\n" + r.body);
}

}  // namespace

uint64_t parseNumber(const std::string& s) {
  uint64_t v = 0;
  auto [end, err] = std::from_chars(s.data(), s.data() + s.size(), v);
  if (err != std::errc() || end != s.data() + s.size() || s.empty())
    throw std::invalid_argument("not a number: '" + s + "'");
  return v;
}

std::string urlDecode(std::string_view s) {
  std::string out;
  for (size_t i = 0; i < s.size(); i++) {
    if (s[i] != '%') {
      out += s[i];
      continue;
    }
    unsigned v = 0;
    if (i + 2 >= s.size() || std::from_chars(&s[i + 1], &s[i + 1] + 2, v, 16).ptr != &s[i + 1] + 2)
      throw std::invalid_argument("bad percent-encoding");
    out += char(v);
    i += 2;
  }
  return out;
}

std::string urlEncode(std::string_view s) {
  static const char* hex = "0123456789ABCDEF";
  std::string out;
  for (unsigned char c : s) {
    if (std::isalnum(c) || (c && std::strchr("-_.~", c))) out += char(c);
    else ((out += '%') += hex[c >> 4]) += hex[c & 15];
  }
  return out;
}

std::string Request::param(const std::string& name, const std::string& fallback) const {
  auto it = query.find(name);
  return it == query.end() ? fallback : it->second;
}
uint64_t Request::number(const std::string& name, uint64_t fallback) const {
  auto it = query.find(name);
  return it == query.end() ? fallback : parseNumber(it->second);
}

int HttpServer::start(const std::string& host, int port, Handler handler) {
  handler_ = std::move(handler);
  listenFd_ = socket(AF_INET, SOCK_STREAM, 0);
  int on = 1;
  setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(uint16_t(port));
  bool ok = inet_pton(AF_INET, host.c_str(), &a.sin_addr) == 1;
  if (!ok || bind(listenFd_, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0 || listen(listenFd_, 128) != 0) {
    std::string why = ok ? std::strerror(errno) : "not an IPv4 address";
    ::close(listenFd_);
    listenFd_ = -1;
    throw std::runtime_error("cannot listen on " + host + ":" + std::to_string(port) + ": " + why);
  }
  socklen_t len = sizeof a;
  getsockname(listenFd_, reinterpret_cast<sockaddr*>(&a), &len);
  stopping_ = false;
  acceptor_ = std::thread([this] { acceptLoop(); });
  return ntohs(a.sin_port);
}

void HttpServer::stop() {
  if (listenFd_ < 0) return;
  stopping_ = true;
  acceptor_.join();
  reap(true);
  ::close(listenFd_);
  listenFd_ = -1;
}

void HttpServer::reap(bool all) {
  std::lock_guard lk(mu_);
  if (all)
    for (auto& c : conns_) shutdown(c->fd, SHUT_RDWR);
  conns_.remove_if([&](auto& c) {
    if (!all && !c->done) return false;
    c->thread.join();
    ::close(c->fd);
    return true;
  });
}

void HttpServer::acceptLoop() {
  while (!stopping_) {
    // Wake up now and then to notice stop() and to clean up finished connections.
    pollfd p{listenFd_, POLLIN, 0};
    int ready = poll(&p, 1, 100);
    reap(false);
    if (ready <= 0) continue;
    int fd = accept(listenFd_, nullptr, nullptr);
    if (fd < 0) continue;
    std::lock_guard lk(mu_);
    if (conns_.size() >= kMaxConns) {
      ::close(fd);
      continue;
    }
    tune(fd, 60000);
    auto c = std::make_unique<Conn>();
    Conn* raw = c.get();
    raw->fd = fd;
    raw->thread = std::thread([this, raw] {
      serve(raw->fd);
      shutdown(raw->fd, SHUT_RDWR);
      raw->done = true;
    });
    conns_.push_back(std::move(c));
  }
}

void HttpServer::serve(int fd) {
  // One connection can carry many requests, one after the other.
  std::string buf;
  while (!stopping_) {
    Request req;
    std::string line;
    Read r = readMessage(fd, buf, line, req.headers, req.body, kMaxRequestBody);
    if (r == Read::Closed) return;
    size_t a = line.find(' '), b = line.rfind(' ');
    if (r == Read::Ok && (a == b || line.compare(b + 1, 7, "HTTP/1.") != 0)) r = Read::Malformed;
    if (r != Read::Ok) {
      sendResponse(fd, {r == Read::TooLarge ? 413 : 400, "{\"error\":\"bad request\"}", "application/json", {}}, false);
      return;
    }
    Response res;
    try {
      req.method = line.substr(0, a);
      std::string target = line.substr(a + 1, b - a - 1);
      size_t q = target.find('?');
      req.path = target.substr(0, q);
      while (q != std::string::npos) {
        size_t next = target.find('&', q + 1);
        std::string pair = target.substr(q + 1, next == std::string::npos ? next : next - q - 1);
        size_t eq = pair.find('=');
        req.query[urlDecode(pair.substr(0, eq))] = eq == std::string::npos ? "" : urlDecode(pair.substr(eq + 1));
        q = next;
      }
      res = handler_(req);
    } catch (const std::invalid_argument& e) {
      std::string msg = e.what();
      std::replace_if(msg.begin(), msg.end(), [](unsigned char c) { return c < 32 || c > 126 || c == '"' || c == '\\'; }, '?');
      res = {400, "{\"error\":\"" + msg + "\"}", "application/json", {}};
    }
    bool keep = lower(req.headers["connection"]) != "close" && line.back() != '0';
    if (!sendResponse(fd, res, keep) || !keep) return;
  }
}

void HttpClient::connect() {
  if (fd_ >= 0) return;
  addrinfo hints{}, *res = nullptr;
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  if (getaddrinfo(host_.c_str(), std::to_string(port_).c_str(), &hints, &res) != 0)
    throw std::runtime_error("cannot resolve " + host_);
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  tune(fd, timeoutMs_);
  int rc = ::connect(fd, res->ai_addr, res->ai_addrlen);
  freeaddrinfo(res);
  if (rc != 0) {
    ::close(fd);
    throw std::runtime_error("cannot connect to " + host_ + ":" + std::to_string(port_));
  }
  std::lock_guard lk(mu_);
  fd_ = fd;
  buf_.clear();
}

void HttpClient::abort() {
  std::lock_guard lk(mu_);
  // Shut down but don't close: the other thread may still be using this fd.
  if (fd_ >= 0) shutdown(fd_, SHUT_RDWR);
}

void HttpClient::close() {
  std::lock_guard lk(mu_);
  if (fd_ >= 0) ::close(fd_);
  fd_ = -1;
}

Response HttpClient::request(const std::string& method, const std::string& target, const std::string& body,
                             const Headers& headers) {
  connect();
  std::string out = method + " " + target + " HTTP/1.1\r\nHost: " + host_ + ":" + std::to_string(port_) +
                    "\r\nContent-Length: " + std::to_string(body.size()) + "\r\n";
  for (auto& [k, v] : headers) out += k + ": " + v + "\r\n";
  Response r;
  std::string line;
  if (!sendAll(fd_, out + "\r\n" + body) ||
      readMessage(fd_, buf_, line, r.headers, r.body, kMaxResponseBody) != Read::Ok || line.size() < 12) {
    close();
    throw std::runtime_error("connection to " + host_ + ":" + std::to_string(port_) + " lost");
  }
  r.status = int(parseNumber(line.substr(9, 3)));
  if (r.headers["connection"] == "close") close();
  return r;
}

}  // namespace kv
