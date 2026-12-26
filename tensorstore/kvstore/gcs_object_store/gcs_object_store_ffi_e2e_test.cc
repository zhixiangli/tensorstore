// Copyright 2026 The TensorStore Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "absl/log/absl_check.h"
#include "absl/log/absl_log.h"
#include "absl/strings/ascii.h"
#include "absl/strings/cord.h"
#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_split.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include <nlohmann/json.hpp>
#include "tensorstore/internal/env.h"
#include "tensorstore/internal/global_initializer.h"
#include "tensorstore/kvstore/batch_util.h"
#include "tensorstore/kvstore/byte_range.h"
#include "tensorstore/kvstore/gcs/gcs_testbench.h"
#include "tensorstore/kvstore/key_range.h"
#include "tensorstore/kvstore/kvstore.h"
#include "tensorstore/kvstore/operations.h"
#include "tensorstore/kvstore/read_result.h"
#include "tensorstore/kvstore/test_matchers.h"
#include "tensorstore/kvstore/test_util.h"
#include "tensorstore/util/status_testutil.h"

namespace {

namespace kvstore = ::tensorstore::kvstore;
using ::gcs_testbench::StorageTestbench;
using ::tensorstore::KeyRange;
using ::tensorstore::KvStore;
using ::tensorstore::internal::KeyValueStoreOpsTestParameters;
using ::tensorstore::internal::MatchesKvsReadResult;
using ::tensorstore::internal::MatchesKvsReadResultNotFound;
using ::tensorstore::internal::MatchesListEntry;

constexpr std::string_view kTestBucket = "test_bucket";
constexpr std::string_view kHttp2Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

bool HasFfiLibEnv() {
  auto env = tensorstore::internal::GetEnv("OBJECT_STORE_GCS_FFI_LIB");
  return env.has_value() && !env->empty();
}

void CloseFd(int& fd) {
  if (fd >= 0) {
    ::close(fd);
    fd = -1;
  }
}

void SetTcpNoDelay(int fd) {
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

// Loopback TCP multiplexer that accepts connections on 127.0.0.1:<mux_port>
// and inspects the leading bytes:
//   - If they match the HTTP/2 connection preface ("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"),
//     relays bidirectionally to StorageTestbench's gRPC port.
//   - Otherwise, relays bidirectionally to StorageTestbench's HTTP port.
//
// Uses a level-triggered wake pipe so Stop() cleanly interrupts accept() and
// all in-flight relay loops and joins every worker thread without leaking fds.
class Http2PrefaceTcpMux {
 public:
  Http2PrefaceTcpMux(int http_port, int grpc_port)
      : http_port_(http_port), grpc_port_(grpc_port) {}

  ~Http2PrefaceTcpMux() { Stop(); }

  Http2PrefaceTcpMux(const Http2PrefaceTcpMux&) = delete;
  Http2PrefaceTcpMux& operator=(const Http2PrefaceTcpMux&) = delete;

  int Start() {
    ABSL_CHECK_EQ(::pipe(wake_pipe_), 0) << "pipe() failed: " << strerror(errno);
    for (int fd : wake_pipe_) {
      ::fcntl(fd, F_SETFD, FD_CLOEXEC);
      int flags = ::fcntl(fd, F_GETFL, 0);
      ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    listen_fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    ABSL_CHECK_GE(listen_fd_, 0) << "socket() failed: " << strerror(errno);

    int one = 1;
    ABSL_CHECK_EQ(::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one,
                               sizeof(one)),
                  0)
        << "setsockopt(SO_REUSEADDR) failed: " << strerror(errno);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    ABSL_CHECK_EQ(
        ::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0)
        << "bind() failed: " << strerror(errno);
    ABSL_CHECK_EQ(::listen(listen_fd_, 128), 0)
        << "listen() failed: " << strerror(errno);

    socklen_t addr_len = sizeof(addr);
    ABSL_CHECK_EQ(::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                                &addr_len),
                  0)
        << "getsockname() failed: " << strerror(errno);
    port_ = ntohs(addr.sin_port);

    accept_thread_ = std::thread([this] { AcceptLoop(); });
    return port_;
  }

  void Stop() {
    if (stop_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    if (wake_pipe_[1] >= 0) {
      char b = 1;
      [[maybe_unused]] ssize_t ignored = ::write(wake_pipe_[1], &b, 1);
    }
    if (accept_thread_.joinable()) {
      accept_thread_.join();
    }
    for (auto& w : workers_) {
      if (w->thread.joinable()) {
        w->thread.join();
      }
    }
    workers_.clear();
    CloseFd(listen_fd_);
    CloseFd(wake_pipe_[0]);
    CloseFd(wake_pipe_[1]);
  }

  int port() const { return port_; }
  int http_connections() const {
    return http_connections_.load(std::memory_order_relaxed);
  }
  int grpc_connections() const {
    return grpc_connections_.load(std::memory_order_relaxed);
  }

 private:
  struct Worker {
    std::thread thread;
    std::atomic<bool> done{false};
  };

  void ReapFinishedWorkers() {
    auto it = workers_.begin();
    while (it != workers_.end()) {
      if ((*it)->done.load(std::memory_order_acquire)) {
        if ((*it)->thread.joinable()) {
          (*it)->thread.join();
        }
        it = workers_.erase(it);
      } else {
        ++it;
      }
    }
  }

  void AcceptLoop() {
    while (!stop_.load(std::memory_order_acquire)) {
      pollfd pfds[2] = {};
      pfds[0].fd = listen_fd_;
      pfds[0].events = POLLIN;
      pfds[1].fd = wake_pipe_[0];
      pfds[1].events = POLLIN;

      int rc = ::poll(pfds, 2, -1);
      if (rc < 0) {
        if (errno == EINTR) continue;
        break;
      }
      if (pfds[1].revents & POLLIN) {
        break;
      }
      if (!(pfds[0].revents & POLLIN)) {
        continue;
      }

      int client_fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC);
      if (client_fd < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
          continue;
        }
        if (stop_.load(std::memory_order_acquire)) break;
        continue;
      }

      ReapFinishedWorkers();
      auto worker = std::make_unique<Worker>();
      Worker* raw_worker = worker.get();
      worker->thread = std::thread([this, client_fd, raw_worker] {
        HandleConnection(client_fd);
        raw_worker->done.store(true, std::memory_order_release);
      });
      workers_.push_back(std::move(worker));
    }
  }

  bool WaitForEvent(int fd, short events) const {
    while (!stop_.load(std::memory_order_acquire)) {
      pollfd pfds[2] = {};
      pfds[0].fd = fd;
      pfds[0].events = events;
      pfds[1].fd = wake_pipe_[0];
      pfds[1].events = POLLIN;
      int rc = ::poll(pfds, 2, -1);
      if (rc < 0) {
        if (errno == EINTR) continue;
        return false;
      }
      if (pfds[1].revents & POLLIN) return false;
      if (pfds[0].revents & (events | POLLHUP | POLLERR)) return true;
    }
    return false;
  }

  bool WriteAll(int fd, const char* data, size_t len) const {
    size_t sent = 0;
    while (sent < len) {
      if (!WaitForEvent(fd, POLLOUT)) return false;
      ssize_t n = ::send(fd, data + sent, len - sent, MSG_NOSIGNAL);
      if (n < 0) {
        if (errno == EINTR) continue;
        return false;
      }
      if (n == 0) return false;
      sent += static_cast<size_t>(n);
    }
    return true;
  }

  int ConnectLoopback(int target_port) const {
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;
    SetTcpNoDelay(fd);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(static_cast<uint16_t>(target_port));

    while (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) <
           0) {
      if (errno == EINTR) continue;
      ::close(fd);
      return -1;
    }
    return fd;
  }

  void HandleConnection(int client_fd) {
    SetTcpNoDelay(client_fd);

    // Read leading bytes incrementally until either we diverge from the
    // 24-byte HTTP/2 connection preface (HTTP/1.1) or match all 24 bytes
    // (HTTP/2 gRPC). Never waits past the first diverging byte so short
    // HTTP/1.1 requests cannot deadlock.
    char prefix[kHttp2Preface.size()];
    size_t prefix_len = 0;
    bool is_http2 = false;

    while (prefix_len < kHttp2Preface.size()) {
      if (!WaitForEvent(client_fd, POLLIN)) {
        ::close(client_fd);
        return;
      }
      ssize_t n = ::recv(client_fd, prefix + prefix_len,
                         kHttp2Preface.size() - prefix_len, 0);
      if (n < 0) {
        if (errno == EINTR) continue;
        ::close(client_fd);
        return;
      }
      if (n == 0) {
        break;
      }
      prefix_len += static_cast<size_t>(n);
      if (std::memcmp(prefix, kHttp2Preface.data(), prefix_len) != 0) {
        is_http2 = false;
        break;
      }
      if (prefix_len == kHttp2Preface.size()) {
        is_http2 = true;
        break;
      }
    }

    if (prefix_len == 0) {
      ::close(client_fd);
      return;
    }

    int target_port = is_http2 ? grpc_port_ : http_port_;
    if (is_http2) {
      grpc_connections_.fetch_add(1, std::memory_order_relaxed);
    } else {
      http_connections_.fetch_add(1, std::memory_order_relaxed);
    }

    int backend_fd = ConnectLoopback(target_port);
    if (backend_fd < 0) {
      ::close(client_fd);
      return;
    }

    if (is_http2) {
      if (!WriteAll(backend_fd, prefix, prefix_len)) {
        ::close(backend_fd);
        ::close(client_fd);
        return;
      }
      RelayBidirectional(client_fd, backend_fd);
    } else {
      RelayHttp1WithTestbenchMultipartFix(
          client_fd, backend_fd, std::string(prefix, prefix_len));
    }

    ::close(backend_fd);
    ::close(client_fd);
  }

  void RelayBidirectional(int client_fd, int backend_fd) const {
    // Bidirectional raw TCP relay with half-close propagation (used for
    // HTTP/2 gRPC streams).
    bool client_eof = false;
    bool backend_eof = false;
    std::vector<char> buf(64 * 1024);

    while (!stop_.load(std::memory_order_acquire) &&
           !(client_eof && backend_eof)) {
      pollfd pfds[3] = {};
      pfds[0].fd = client_eof ? -1 : client_fd;
      pfds[0].events = POLLIN;
      pfds[1].fd = backend_eof ? -1 : backend_fd;
      pfds[1].events = POLLIN;
      pfds[2].fd = wake_pipe_[0];
      pfds[2].events = POLLIN;

      int rc = ::poll(pfds, 3, -1);
      if (rc < 0) {
        if (errno == EINTR) continue;
        break;
      }
      if (pfds[2].revents & POLLIN) {
        break;
      }

      if (!client_eof && (pfds[0].revents & (POLLIN | POLLHUP | POLLERR))) {
        ssize_t n = ::recv(client_fd, buf.data(), buf.size(), 0);
        if (n < 0) {
          if (errno != EINTR) break;
        } else if (n == 0) {
          client_eof = true;
          ::shutdown(backend_fd, SHUT_WR);
        } else if (!WriteAll(backend_fd, buf.data(), static_cast<size_t>(n))) {
          break;
        }
      }

      if (!backend_eof && (pfds[1].revents & (POLLIN | POLLHUP | POLLERR))) {
        ssize_t n = ::recv(backend_fd, buf.data(), buf.size(), 0);
        if (n < 0) {
          if (errno != EINTR) break;
        } else if (n == 0) {
          backend_eof = true;
          ::shutdown(client_fd, SHUT_WR);
        } else if (!WriteAll(client_fd, buf.data(), static_cast<size_t>(n))) {
          break;
        }
      }
    }
  }

  // Adapts an emulator-only quirk in `@com_google_storagetestbench`:
  // `testbench/common.py:parse_multipart()` unconditionally indexes
  // `decoder.parts[1].headers[b"content-type"]` and crashes with HTTP 500
  // (`KeyError: b'content-type'`) when the media part of a `multipart/related`
  // upload omits a `Content-Type` header. Real GCS accepts this (defaulting to
  // `application/octet-stream`), and `google-cloud-storage` 1.23's
  // `single_shot_builder` omits `Content-Type` on the media part.
  //
  // For HTTP/1.1 `POST ... uploadType=multipart ...` requests whose 2nd
  // multipart part lacks `Content-Type`, this relay injects
  // `Content-Type: application/octet-stream\r\n` into part 2 and updates
  // framing to `Content-Length`. All other HTTP/1.1 requests are forwarded
  // verbatim.
  void RelayHttp1WithTestbenchMultipartFix(int client_fd, int backend_fd,
                                           std::string client_buf) const {
    bool backend_eof = false;
    std::vector<char> io_buf(64 * 1024);

    auto read_more_from_client = [&]() -> bool {
      while (!stop_.load(std::memory_order_acquire)) {
        pollfd pfds[3] = {};
        pfds[0].fd = client_fd;
        pfds[0].events = POLLIN;
        pfds[1].fd = backend_eof ? -1 : backend_fd;
        pfds[1].events = POLLIN;
        pfds[2].fd = wake_pipe_[0];
        pfds[2].events = POLLIN;

        int rc = ::poll(pfds, 3, -1);
        if (rc < 0) {
          if (errno == EINTR) continue;
          return false;
        }
        if (pfds[2].revents & POLLIN) return false;

        if (!backend_eof && (pfds[1].revents & (POLLIN | POLLHUP | POLLERR))) {
          ssize_t n = ::recv(backend_fd, io_buf.data(), io_buf.size(), 0);
          if (n < 0) {
            if (errno != EINTR) return false;
          } else if (n == 0) {
            backend_eof = true;
            ::shutdown(client_fd, SHUT_WR);
          } else if (!WriteAll(client_fd, io_buf.data(),
                               static_cast<size_t>(n))) {
            return false;
          }
        }

        if (pfds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
          ssize_t n = ::recv(client_fd, io_buf.data(), io_buf.size(), 0);
          if (n < 0) {
            if (errno == EINTR) continue;
            return false;
          }
          if (n == 0) return false;
          client_buf.append(io_buf.data(), static_cast<size_t>(n));
          return true;
        }
      }
      return false;
    };

    auto ensure_bytes = [&](size_t n) -> bool {
      while (client_buf.size() < n) {
        if (!read_more_from_client()) return false;
      }
      return true;
    };

    auto read_line = [&](std::string& out_line) -> bool {
      while (true) {
        size_t pos = client_buf.find("\r\n");
        if (pos != std::string::npos) {
          out_line.assign(client_buf.data(), pos);
          client_buf.erase(0, pos + 2);
          return true;
        }
        if (!read_more_from_client()) return false;
      }
    };

    while (!stop_.load(std::memory_order_acquire)) {
      // Read HTTP/1.1 request head up to "\r\n\r\n".
      size_t hdr_end = std::string::npos;
      while ((hdr_end = client_buf.find("\r\n\r\n")) == std::string::npos) {
        if (!read_more_from_client()) {
          // Client closed cleanly (or error); drain backend response bytes.
          goto drain_backend;
        }
      }

      std::string head = client_buf.substr(0, hdr_end + 4);
      client_buf.erase(0, hdr_end + 4);

      size_t first_crlf = head.find("\r\n");
      std::string_view req_line(head.data(), first_crlf);
      std::string_view headers_block(head.data() + first_crlf + 2,
                                     head.size() - first_crlf - 4);

      bool is_chunked = false;
      std::optional<size_t> content_length;
      std::string multipart_boundary;

      for (std::string_view line : absl::StrSplit(headers_block, "\r\n")) {
        if (line.empty()) continue;
        size_t colon = line.find(':');
        if (colon == std::string_view::npos) continue;
        std::string_view name = absl::StripAsciiWhitespace(line.substr(0, colon));
        std::string_view val = absl::StripAsciiWhitespace(line.substr(colon + 1));
        if (absl::EqualsIgnoreCase(name, "transfer-encoding") &&
            absl::StrContainsIgnoreCase(val, "chunked")) {
          is_chunked = true;
        } else if (absl::EqualsIgnoreCase(name, "content-length")) {
          size_t len = 0;
          if (absl::SimpleAtoi(val, &len)) {
            content_length = len;
          }
        } else if (absl::EqualsIgnoreCase(name, "content-type") &&
                   absl::StartsWithIgnoreCase(val, "multipart/related")) {
          size_t bpos = val.find("boundary=");
          if (bpos != std::string_view::npos) {
            std::string_view b = val.substr(bpos + 9);
            size_t semi = b.find(';');
            if (semi != std::string_view::npos) b = b.substr(0, semi);
            b = absl::StripAsciiWhitespace(b);
            if (b.size() >= 2 && b.front() == '"' && b.back() == '"') {
              b = b.substr(1, b.size() - 2);
            }
            multipart_boundary = std::string(b);
          }
        }
      }

      bool should_patch = absl::StartsWith(req_line, "POST ") &&
                          absl::StrContains(req_line, "uploadType=multipart") &&
                          !multipart_boundary.empty() &&
                          (is_chunked || content_length.has_value());

      if (!should_patch) {
        if (!WriteAll(backend_fd, head.data(), head.size())) return;
        if (is_chunked) {
          // Forward chunked body verbatim.
          while (true) {
            std::string size_line;
            if (!read_line(size_line)) return;
            std::string raw_line = absl::StrCat(size_line, "\r\n");
            if (!WriteAll(backend_fd, raw_line.data(), raw_line.size())) return;
            size_t semi = size_line.find(';');
            std::string_view hex_sv =
                absl::StripAsciiWhitespace(std::string_view(size_line).substr(0, semi));
            size_t chunk_size = 0;
            if (!absl::SimpleHexAtoi(hex_sv, &chunk_size)) return;
            if (chunk_size == 0) {
              // Forward trailers until empty line.
              while (true) {
                std::string trailer;
                if (!read_line(trailer)) return;
                std::string raw_t = absl::StrCat(trailer, "\r\n");
                if (!WriteAll(backend_fd, raw_t.data(), raw_t.size())) return;
                if (trailer.empty()) break;
              }
              break;
            }
            if (!ensure_bytes(chunk_size + 2)) return;
            if (!WriteAll(backend_fd, client_buf.data(), chunk_size + 2)) return;
            client_buf.erase(0, chunk_size + 2);
          }
        } else if (content_length.has_value() && *content_length > 0) {
          size_t remaining = *content_length;
          while (remaining > 0) {
            if (client_buf.empty() && !read_more_from_client()) return;
            size_t take = std::min(remaining, client_buf.size());
            if (!WriteAll(backend_fd, client_buf.data(), take)) return;
            client_buf.erase(0, take);
            remaining -= take;
          }
        }
        continue;
      }

      // Read full multipart body (decoded if chunked).
      std::string body;
      if (is_chunked) {
        while (true) {
          std::string size_line;
          if (!read_line(size_line)) return;
          size_t semi = size_line.find(';');
          std::string_view hex_sv =
              absl::StripAsciiWhitespace(std::string_view(size_line).substr(0, semi));
          size_t chunk_size = 0;
          if (!absl::SimpleHexAtoi(hex_sv, &chunk_size)) return;
          if (chunk_size == 0) {
            while (true) {
              std::string trailer;
              if (!read_line(trailer)) return;
              if (trailer.empty()) break;
            }
            break;
          }
          if (!ensure_bytes(chunk_size + 2)) return;
          body.append(client_buf.data(), chunk_size);
          client_buf.erase(0, chunk_size + 2);
        }
      } else {
        size_t remaining = *content_length;
        body.reserve(remaining);
        while (remaining > 0) {
          if (client_buf.empty() && !read_more_from_client()) return;
          size_t take = std::min(remaining, client_buf.size());
          body.append(client_buf.data(), take);
          client_buf.erase(0, take);
          remaining -= take;
        }
      }

      // Locate part 2 in `body` (the second occurrence of "--<boundary>\r\n")
      // and inject `Content-Type: application/octet-stream\r\n` if missing.
      const std::string delim = absl::StrCat("--", multipart_boundary, "\r\n");
      size_t first_part = body.find(delim);
      if (first_part != std::string::npos) {
        size_t second_part = body.find(delim, first_part + delim.size());
        if (second_part != std::string::npos) {
          size_t part2_hdr_start = second_part + delim.size();
          if (absl::StartsWith(
                  std::string_view(body).substr(part2_hdr_start), "\r\n")) {
            body.insert(part2_hdr_start,
                        "Content-Type: application/octet-stream\r\n");
          } else {
            size_t part2_hdr_end = body.find("\r\n\r\n", part2_hdr_start);
            if (part2_hdr_end != std::string::npos) {
              std::string_view part2_hdrs(body.data() + part2_hdr_start,
                                          part2_hdr_end - part2_hdr_start);
              if (!absl::StrContainsIgnoreCase(part2_hdrs, "content-type:")) {
                body.insert(part2_hdr_end + 2,
                            "Content-Type: application/octet-stream\r\n");
              }
            }
          }
        }
      }

      // Rebuild HTTP/1.1 request head with updated Content-Length.
      std::string out_head;
      out_head.reserve(head.size() + 32);
      absl::StrAppend(&out_head, req_line, "\r\n");
      for (std::string_view line : absl::StrSplit(headers_block, "\r\n")) {
        if (line.empty()) continue;
        size_t colon = line.find(':');
        if (colon != std::string_view::npos) {
          std::string_view name = absl::StripAsciiWhitespace(line.substr(0, colon));
          if (absl::EqualsIgnoreCase(name, "transfer-encoding") ||
              absl::EqualsIgnoreCase(name, "content-length")) {
            continue;
          }
        }
        absl::StrAppend(&out_head, line, "\r\n");
      }
      absl::StrAppend(&out_head, "Content-Length: ", body.size(), "\r\n\r\n");

      if (!WriteAll(backend_fd, out_head.data(), out_head.size())) return;
      if (!body.empty() && !WriteAll(backend_fd, body.data(), body.size())) {
        return;
      }
    }

  drain_backend:
    ::shutdown(backend_fd, SHUT_WR);
    while (!stop_.load(std::memory_order_acquire) && !backend_eof) {
      if (!WaitForEvent(backend_fd, POLLIN)) break;
      ssize_t n = ::recv(backend_fd, io_buf.data(), io_buf.size(), 0);
      if (n < 0) {
        if (errno == EINTR) continue;
        break;
      }
      if (n == 0) {
        backend_eof = true;
        ::shutdown(client_fd, SHUT_WR);
        break;
      }
      if (!WriteAll(client_fd, io_buf.data(), static_cast<size_t>(n))) break;
    }
  }

  int http_port_;
  int grpc_port_;
  int listen_fd_ = -1;
  int port_ = 0;
  int wake_pipe_[2] = {-1, -1};
  std::atomic<bool> stop_{false};
  std::atomic<int> http_connections_{0};
  std::atomic<int> grpc_connections_{0};
  std::thread accept_thread_;
  std::vector<std::unique_ptr<Worker>> workers_;
};

struct E2eFixture {
  std::unique_ptr<StorageTestbench> testbench;
  std::unique_ptr<Http2PrefaceTcpMux> mux;
  std::string mux_endpoint;
  std::string grpc_endpoint;

  void EnsureStarted() {
    if (testbench != nullptr) return;
    testbench = std::make_unique<StorageTestbench>();
    testbench->SpawnProcess();
    grpc_endpoint = testbench->grpc_address();
    ABSL_LOG(INFO) << "StorageTestbench started: http="
                   << testbench->http_address() << " grpc=" << grpc_endpoint;
    auto status = StorageTestbench::CreateBucket(grpc_endpoint,
                                                 std::string(kTestBucket));
    ABSL_CHECK_OK(status) << "Failed to create testbench bucket";

    mux = std::make_unique<Http2PrefaceTcpMux>(testbench->http_port,
                                               testbench->grpc_port);
    int mux_port = mux->Start();
    mux_endpoint = absl::StrFormat("http://127.0.0.1:%d", mux_port);
    ABSL_LOG(INFO) << "HTTP/2-preface TCP mux listening on " << mux_endpoint;
  }

  void TearDown() {
    if (mux != nullptr) {
      ABSL_LOG(INFO) << "Stopping TCP mux (http_conns="
                     << mux->http_connections()
                     << ", grpc_conns=" << mux->grpc_connections() << ")";
      mux->Stop();
      mux.reset();
    }
    testbench.reset();
  }
};

E2eFixture& GetFixture() {
  static E2eFixture* fixture = new E2eFixture();
  return *fixture;
}

class E2eTestEnvironment : public ::testing::Environment {
 public:
  void SetUp() override { ::signal(SIGPIPE, SIG_IGN); }
  void TearDown() override { GetFixture().TearDown(); }
};

TENSORSTORE_GLOBAL_INITIALIZER {
  ::testing::AddGlobalTestEnvironment(new E2eTestEnvironment());
}

KvStore OpenObjectStore(std::string_view read_mode, std::string path = "") {
  auto& fixture = GetFixture();
  fixture.EnsureStarted();
  ::nlohmann::json spec = {
      {"driver", "gcs_object_store"},
      {"bucket", kTestBucket},
      {"endpoint", fixture.mux_endpoint},
      {"read_mode", read_mode},
      {"experimental_gcs_grpc_credentials", {{"type", "insecure"}}},
  };
  if (!path.empty()) {
    spec["path"] = std::move(path);
  }
  return kvstore::Open(spec).value();
}

KvStore OpenOcdbtObjectStore(std::string_view read_mode,
                             std::string path = "") {
  auto& fixture = GetFixture();
  fixture.EnsureStarted();
  return kvstore::Open({
                           {"driver", "ocdbt"},
                           {"base",
                            {
                                {"driver", "gcs_object_store"},
                                {"bucket", kTestBucket},
                                {"endpoint", fixture.mux_endpoint},
                                {"read_mode", read_mode},
                                {"experimental_gcs_grpc_credentials",
                                 {{"type", "insecure"}}},
                                {"path", std::move(path)},
                            }},
                       })
      .value();
}

KvStore OpenGcsGrpcStore(std::string path = "") {
  auto& fixture = GetFixture();
  fixture.EnsureStarted();
  ::nlohmann::json spec = {
      {"driver", "gcs_grpc"},
      {"endpoint", fixture.grpc_endpoint},
      {"num_channels", 1},
      {"bucket", kTestBucket},
  };
  if (!path.empty()) {
    spec["path"] = std::move(path);
  }
  return kvstore::Open(spec).value();
}

#define REQUIRE_FFI_LIB_OR_SKIP()                                   \
  do {                                                              \
    if (!HasFfiLibEnv()) {                                          \
      GTEST_SKIP() << "OBJECT_STORE_GCS_FFI_LIB is not set; "       \
                      "skipping real-.so E2E test";                 \
    }                                                               \
  } while (false)

TENSORSTORE_GLOBAL_INITIALIZER {
  {
    KeyValueStoreOpsTestParameters params;
    params.test_name = "Http";
    params.get_store = [](auto callback) {
      REQUIRE_FFI_LIB_OR_SKIP();
      callback(OpenObjectStore("http", "ops_http/"));
    };
    params.test_list_without_prefix = false;
    params.test_list_prefix = "list/";
    params.value_size = 2 * 1024;
    RegisterKeyValueStoreOpsTests(params);
  }
  {
    KeyValueStoreOpsTestParameters params;
    params.test_name = "Auto";
    params.get_store = [](auto callback) {
      REQUIRE_FFI_LIB_OR_SKIP();
      callback(OpenObjectStore("auto", "ops_auto/"));
    };
    params.test_list_without_prefix = false;
    params.test_list_prefix = "list/";
    params.value_size = 2 * 1024;
    RegisterKeyValueStoreOpsTests(params);
  }
}

TEST(GcsObjectStoreFfiE2eTest, BatchRead) {
  REQUIRE_FFI_LIB_OR_SKIP();
  auto store = OpenObjectStore("http", "batch_read/");
  tensorstore::internal::BatchReadGenericCoalescingTestOptions options;
  options.coalescing_options = tensorstore::internal_kvstore_batch::
      kDefaultRemoteStorageCoalescingOptions;
  options.coalescing_options.target_coalesced_size =
      std::numeric_limits<int64_t>::max();
  options.metric_prefix = "/tensorstore/kvstore/gcs_object_store/";
  tensorstore::internal::TestBatchReadGenericCoalescing(store, options);
}

TEST(GcsObjectStoreFfiE2eTest, OcdbtBasic) {
  REQUIRE_FFI_LIB_OR_SKIP();
  auto store = OpenOcdbtObjectStore("http", "ocdbt/");
  EXPECT_THAT(kvstore::Read(store, "key1").result(),
              MatchesKvsReadResultNotFound());

  TENSORSTORE_ASSERT_OK(kvstore::Write(store, "key1", absl::Cord("value1")));
  TENSORSTORE_ASSERT_OK(kvstore::Write(store, "key2", absl::Cord("value2")));
  TENSORSTORE_ASSERT_OK(
      kvstore::Write(store, "prefix/key3", absl::Cord("value3")));

  EXPECT_THAT(kvstore::Read(store, "key1").result(),
              MatchesKvsReadResult(absl::Cord("value1")));
  EXPECT_THAT(kvstore::Read(store, "key2").result(),
              MatchesKvsReadResult(absl::Cord("value2")));
  EXPECT_THAT(kvstore::Read(store, "prefix/key3").result(),
              MatchesKvsReadResult(absl::Cord("value3")));

  TENSORSTORE_ASSERT_OK(
      kvstore::Write(store, "key1", absl::Cord("value1_updated")));
  EXPECT_THAT(kvstore::Read(store, "key1").result(),
              MatchesKvsReadResult(absl::Cord("value1_updated")));

  {
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto list_result,
                                     kvstore::ListFuture(store).result());
    EXPECT_THAT(list_result,
                ::testing::UnorderedElementsAre(
                    MatchesListEntry("key1"), MatchesListEntry("key2"),
                    MatchesListEntry("prefix/key3")));
  }

  {
    kvstore::ListOptions list_options;
    list_options.range = KeyRange::Prefix("prefix/");
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(
        auto list_result, kvstore::ListFuture(store, list_options).result());
    EXPECT_THAT(list_result,
                ::testing::ElementsAre(MatchesListEntry("prefix/key3")));
  }

  TENSORSTORE_ASSERT_OK(kvstore::Delete(store, "key1"));
  EXPECT_THAT(kvstore::Read(store, "key1").result(),
              MatchesKvsReadResultNotFound());
  EXPECT_THAT(kvstore::Read(store, "key2").result(),
              MatchesKvsReadResult(absl::Cord("value2")));
}

TEST(GcsObjectStoreFfiE2eTest, OcdbtConcurrentWrites) {
  REQUIRE_FFI_LIB_OR_SKIP();
  tensorstore::internal::TestConcurrentWritesOptions options;
  auto store = OpenOcdbtObjectStore("http", "ocdbt_concurrent/");
  options.get_store = [&] { return store; };
  options.num_iterations = 0x1f;
  tensorstore::internal::TestConcurrentWrites(options);
}

TEST(GcsObjectStoreFfiE2eTest, FreshReadAfterExternalOverwrite) {
  REQUIRE_FFI_LIB_OR_SKIP();
  auto writer = OpenGcsGrpcStore("freshness/");
  auto reader = OpenObjectStore("bidi", "freshness/");
  TENSORSTORE_ASSERT_OK(kvstore::Write(writer, "k", absl::Cord("old-value")));
  kvstore::ReadOptions options;
  options.staleness_bound = absl::InfinitePast();
  options.byte_range = {0, 3};
  EXPECT_THAT(kvstore::Read(reader, "k", options).result(),
              MatchesKvsReadResult(absl::Cord("old")));
  options.byte_range = {4, 9};
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto cached, kvstore::Read(reader, "k", options).result());
  EXPECT_EQ(cached.value, absl::Cord("value"));
  EXPECT_NE(cached.stamp.time, absl::InfinitePast());
  TENSORSTORE_ASSERT_OK(kvstore::Write(writer, "k", absl::Cord("new-value")));
  EXPECT_THAT(kvstore::Read(reader, "k").result(),
              MatchesKvsReadResult(absl::Cord("new-value")));
  TENSORSTORE_ASSERT_OK(kvstore::Delete(writer, "k"));
  EXPECT_THAT(kvstore::Read(reader, "k").result(),
              MatchesKvsReadResultNotFound());
}

TEST(GcsObjectStoreFfiE2eTest, StrictAfterCachedRead) {
  REQUIRE_FFI_LIB_OR_SKIP();
  auto writer = OpenGcsGrpcStore("strict_after_cached/");
  auto reader = OpenObjectStore("bidi", "strict_after_cached/");

  auto warm_and_verify_cache = [&](const tensorstore::StorageGeneration& gen,
                                   std::string_view expected_prefix,
                                   std::string_view expected_mid) {
    kvstore::ReadOptions opts;
    opts.staleness_bound = absl::InfinitePast();
    opts.byte_range = {0, static_cast<int64_t>(expected_prefix.size())};
    auto warm = kvstore::Read(reader, "k", opts).result().value();
    const absl::Time after_warm = absl::Now();
    EXPECT_EQ(warm.value, absl::Cord(expected_prefix));
    EXPECT_EQ(warm.stamp.generation, gen);
    EXPECT_NE(warm.stamp.time, absl::InfinitePast());

    absl::SleepFor(absl::Milliseconds(25));
    const absl::Time before_cached = absl::Now();
    opts.byte_range = {
        static_cast<int64_t>(expected_prefix.size()),
        static_cast<int64_t>(expected_prefix.size() + expected_mid.size())};
    auto cached = kvstore::Read(reader, "k", opts).result().value();
    EXPECT_EQ(cached.value, absl::Cord(expected_mid));
    EXPECT_EQ(cached.stamp.generation, gen);
    EXPECT_LE(cached.stamp.time, after_warm);
    EXPECT_LT(cached.stamp.time, before_cached);
    return std::make_pair(after_warm, cached);
  };

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written_v1,
      kvstore::Write(writer, "k", absl::Cord("v1-old-value-data")).result());

  // 1. Warm cache with v1 and verify consecutive unconditional nonempty
  //    InfinitePast reads preserve the exact original validation timestamp.
  auto [after_warm_v1, cached_v1] =
      warm_and_verify_cache(written_v1.generation, "v1-", "old");
  absl::SleepFor(absl::Milliseconds(25));
  {
    kvstore::ReadOptions opts;
    opts.staleness_bound = absl::InfinitePast();
    opts.byte_range = {7, 12};
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(
        auto cached2, kvstore::Read(reader, "k", opts).result());
    EXPECT_EQ(cached2.value, absl::Cord("value"));
    EXPECT_EQ(cached2.stamp.generation, written_v1.generation);
    EXPECT_EQ(cached2.stamp.time, cached_v1.stamp.time);
  }

  // 2. Conditional if_equal InfinitePast read while cache STILL holds v1:
  //    external overwrite to v2 must cause live validation and abort.
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written_v2,
      kvstore::Write(writer, "k", absl::Cord("v2-cond-eq-value!")).result());
  ASSERT_NE(written_v2.generation, written_v1.generation);
  {
    kvstore::ReadOptions cond_eq;
    cond_eq.staleness_bound = absl::InfinitePast();
    cond_eq.generation_conditions.if_equal = written_v1.generation;
    cond_eq.byte_range = {0, 3};
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(
        auto res, kvstore::Read(reader, "k", cond_eq).result());
    EXPECT_EQ(res.state, kvstore::ReadResult::kUnspecified);
  }

  // 3. Conditional if_not_equal InfinitePast read while cache STILL holds v1:
  //    must bypass stale v1 cache, validate live, and return v2.
  {
    absl::SleepFor(absl::Milliseconds(25));
    const absl::Time before_cond_neq = absl::Now();
    kvstore::ReadOptions cond_neq;
    cond_neq.staleness_bound = absl::InfinitePast();
    cond_neq.generation_conditions.if_not_equal = written_v1.generation;
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(
        auto res, kvstore::Read(reader, "k", cond_neq).result());
    EXPECT_EQ(res.state, kvstore::ReadResult::kValue);
    EXPECT_EQ(res.value, absl::Cord("v2-cond-eq-value!"));
    EXPECT_EQ(res.stamp.generation, written_v2.generation);
    EXPECT_GE(res.stamp.time, before_cond_neq);
  }

  // 4. Re-warm cache to v2, then externally overwrite to v3; finite
  //    staleness_bound strictly older than v2's cached validation time MUST
  //    still bypass the stale v2 cache (only InfinitePast caches), validate
  //    live, return v3, and advance stamp.time.
  auto [after_warm_v2, cached_v2] =
      warm_and_verify_cache(written_v2.generation, "v2-", "cond");
  (void)after_warm_v2;
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written_v3,
      kvstore::Write(writer, "k", absl::Cord("v3-finite-bound!!")).result());
  ASSERT_NE(written_v3.generation, written_v2.generation);
  {
    absl::SleepFor(absl::Milliseconds(25));
    const absl::Time before_finite = absl::Now();
    kvstore::ReadOptions finite_opts;
    finite_opts.staleness_bound = cached_v2.stamp.time - absl::Seconds(1);
    ASSERT_LT(finite_opts.staleness_bound, cached_v2.stamp.time);
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(
        auto res, kvstore::Read(reader, "k", finite_opts).result());
    EXPECT_EQ(res.value, absl::Cord("v3-finite-bound!!"));
    EXPECT_EQ(res.stamp.generation, written_v3.generation);
    EXPECT_GE(res.stamp.time, before_finite);
  }

  // 5. Re-warm cache to v3, then externally overwrite to v4; 0-byte
  //    InfinitePast probe MUST bypass stale v3 cache, validate live, observe
  //    v4's generation, and advance stamp.time.
  (void)warm_and_verify_cache(written_v3.generation, "v3-", "fini");
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto written_v4,
      kvstore::Write(writer, "k", absl::Cord("v4-zero-byte-prb!")).result());
  ASSERT_NE(written_v4.generation, written_v3.generation);
  {
    absl::SleepFor(absl::Milliseconds(25));
    const absl::Time before_probe = absl::Now();
    kvstore::ReadOptions empty_probe;
    empty_probe.staleness_bound = absl::InfinitePast();
    empty_probe.byte_range = {0, 0};
    TENSORSTORE_ASSERT_OK_AND_ASSIGN(
        auto probed, kvstore::Read(reader, "k", empty_probe).result());
    EXPECT_EQ(probed.state, kvstore::ReadResult::kValue);
    EXPECT_EQ(probed.value, absl::Cord());
    EXPECT_EQ(probed.stamp.generation, written_v4.generation);
    EXPECT_GE(probed.stamp.time, before_probe);
  }

  // 6. Re-warm cache to v4, then externally delete; default strict read MUST
  //    bypass stale v4 cache and observe NotFound.
  (void)warm_and_verify_cache(written_v4.generation, "v4-", "zero");
  TENSORSTORE_ASSERT_OK(kvstore::Delete(writer, "k"));
  EXPECT_THAT(kvstore::Read(reader, "k").result(),
              MatchesKvsReadResultNotFound());
}

TEST(GcsObjectStoreFfiE2eTest, RawKeysSuffixAndEmptyRanges) {
  REQUIRE_FFI_LIB_OR_SKIP();
  for (std::string_view mode : {"auto", "bidi", "http"}) {
    SCOPED_TRACE(mode);
    const std::string prefix = absl::StrCat("raw_ranges_", mode, "/");
    auto store = OpenObjectStore(mode, prefix);

    // Raw keys that would be normalized or rejected by canonical Path::parse.
    const std::vector<std::string> raw_keys = {
        "a//b",
        "trailing/",
        "a%2Fb",
        "with space/file.bin",
    };
    const absl::Cord payload("0123456789abcdef");
    for (const auto& k : raw_keys) {
      SCOPED_TRACE(k);
      TENSORSTORE_ASSERT_OK(kvstore::Write(store, k, payload));
      EXPECT_THAT(kvstore::Read(store, k).result(),
                  MatchesKvsReadResult(payload));

      // Suffix length (last 5 bytes) and exact-size suffix length (16 bytes).
      kvstore::ReadOptions suffix_opts;
      suffix_opts.byte_range =
          tensorstore::OptionalByteRangeRequest::SuffixLength(5);
      EXPECT_THAT(kvstore::Read(store, k, suffix_opts).result(),
                  MatchesKvsReadResult(absl::Cord("bcdef")));

      suffix_opts.byte_range =
          tensorstore::OptionalByteRangeRequest::SuffixLength(payload.size());
      EXPECT_THAT(kvstore::Read(store, k, suffix_opts).result(),
                  MatchesKvsReadResult(payload));

      // Suffix length exceeding object size must fail with kOutOfRange (no
      // clamping). StorageTestbench's HTTP endpoint emits a malformed negative
      // Content-Range header for `bytes=-1024` > size, so verify on auto/bidi
      // here (HTTP suffix overflow is covered in Rust unit tests).
      if (mode != "http") {
        suffix_opts.byte_range =
            tensorstore::OptionalByteRangeRequest::SuffixLength(1024);
        EXPECT_THAT(kvstore::Read(store, k, suffix_opts).result(),
                    tensorstore::StatusIs(absl::StatusCode::kOutOfRange));
      }

      // Suffix from offset 10 to EOF, at EOF (empty), and past EOF (OOB).
      suffix_opts.byte_range =
          tensorstore::OptionalByteRangeRequest::Suffix(10);
      EXPECT_THAT(kvstore::Read(store, k, suffix_opts).result(),
                  MatchesKvsReadResult(absl::Cord("abcdef")));

      suffix_opts.byte_range =
          tensorstore::OptionalByteRangeRequest::Suffix(payload.size());
      EXPECT_THAT(kvstore::Read(store, k, suffix_opts).result(),
                  MatchesKvsReadResult(absl::Cord()));

      suffix_opts.byte_range =
          tensorstore::OptionalByteRangeRequest::Suffix(payload.size() + 1);
      EXPECT_THAT(kvstore::Read(store, k, suffix_opts).result(),
                  tensorstore::StatusIs(absl::StatusCode::kOutOfRange));

      // 0-byte bounded probes at start and EOF.
      kvstore::ReadOptions zero_opts;
      zero_opts.byte_range = {0, 0};
      EXPECT_THAT(kvstore::Read(store, k, zero_opts).result(),
                  MatchesKvsReadResult(absl::Cord()));
      zero_opts.byte_range = {static_cast<int64_t>(payload.size()),
                              static_cast<int64_t>(payload.size())};
      EXPECT_THAT(kvstore::Read(store, k, zero_opts).result(),
                  MatchesKvsReadResult(absl::Cord()));

      // Out-of-range bounded request does NOT clamp (returns kOutOfRange).
      kvstore::ReadOptions oob_opts;
      oob_opts.byte_range = {0, static_cast<int64_t>(payload.size()) + 4};
      EXPECT_THAT(kvstore::Read(store, k, oob_opts).result(),
                  tensorstore::StatusIs(absl::StatusCode::kOutOfRange));

      // Delete key to release its pooled BidiReadObject stream before opening
      // the next key (StorageTestbench's Python gRPC server has a small fixed
      // worker pool).
      TENSORSTORE_ASSERT_OK(kvstore::Delete(store, k));
    }

    // Top-level leading-slash raw key without driver path prefix.
    // (Werkzeug in StorageTestbench issues an HTTP 308 redirect on
    // `/o/%2F...`, so verify via auto/bidi here; Rust unit tests cover HTTP.)
    if (mode != "http") {
      auto root_store = OpenObjectStore(mode);
      const std::string leading_key = absl::StrCat("/leading_", mode, "_key");
      TENSORSTORE_ASSERT_OK(kvstore::Write(root_store, leading_key, payload));
      EXPECT_THAT(kvstore::Read(root_store, leading_key).result(),
                  MatchesKvsReadResult(payload));
      TENSORSTORE_ASSERT_OK(kvstore::Delete(root_store, leading_key));
    }

    // Empty 0-byte object handling across full, [0, 0), and suffix overflow.
    TENSORSTORE_ASSERT_OK(kvstore::Write(store, "empty_obj", absl::Cord()));
    EXPECT_THAT(kvstore::Read(store, "empty_obj").result(),
                MatchesKvsReadResult(absl::Cord()));
    {
      kvstore::ReadOptions opts;
      opts.byte_range = {0, 0};
      EXPECT_THAT(kvstore::Read(store, "empty_obj", opts).result(),
                  MatchesKvsReadResult(absl::Cord()));
      if (mode != "http") {
        opts.byte_range =
            tensorstore::OptionalByteRangeRequest::SuffixLength(16);
        EXPECT_THAT(kvstore::Read(store, "empty_obj", opts).result(),
                    tensorstore::StatusIs(absl::StatusCode::kOutOfRange));
      }
    }
    TENSORSTORE_ASSERT_OK(kvstore::Delete(store, "empty_obj"));
  }
}

TEST(GcsObjectStoreFfiE2eTest, CoexistenceWithGcsGrpc) {
  REQUIRE_FFI_LIB_OR_SKIP();
  auto grpc_store = OpenGcsGrpcStore("coexistence/");
  auto obj_store = OpenObjectStore("auto", "coexistence/");

  // Write with gcs_grpc, read with gcs_object_store.
  const absl::Cord from_grpc("written-by-gcs-grpc-payload");
  TENSORSTORE_ASSERT_OK(kvstore::Write(grpc_store, "from_grpc", from_grpc));
  EXPECT_THAT(kvstore::Read(obj_store, "from_grpc").result(),
              MatchesKvsReadResult(from_grpc));

  // Write with gcs_object_store, read with gcs_grpc.
  const absl::Cord from_obj("written-by-gcs-object-store-payload");
  TENSORSTORE_ASSERT_OK(kvstore::Write(obj_store, "from_obj", from_obj));
  EXPECT_THAT(kvstore::Read(grpc_store, "from_obj").result(),
              MatchesKvsReadResult(from_obj));

  // Verify both drivers see the same listed keys.
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto grpc_list,
                                   kvstore::ListFuture(grpc_store).result());
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(auto obj_list,
                                   kvstore::ListFuture(obj_store).result());
  EXPECT_THAT(grpc_list,
              ::testing::UnorderedElementsAre(MatchesListEntry("from_grpc"),
                                              MatchesListEntry("from_obj")));
  EXPECT_THAT(obj_list,
              ::testing::UnorderedElementsAre(MatchesListEntry("from_grpc"),
                                              MatchesListEntry("from_obj")));
}

TEST(GcsObjectStoreFfiE2ETest, MultiChunkCordZeroCopyWrite) {
  REQUIRE_FFI_LIB_OR_SKIP();
  constexpr size_t kChunkSize = 16 * 1024;
  constexpr size_t kNumChunks = 4;

  std::string expected;
  expected.reserve(kChunkSize * kNumChunks);
  absl::Cord payload;
  for (size_t c = 0; c < kNumChunks; ++c) {
    auto chunk = std::make_shared<std::string>(kChunkSize, '\0');
    for (size_t i = 0; i < kChunkSize; ++i) {
      (*chunk)[i] = static_cast<char>((c * 131 + i * 17 + 7) & 0xff);
    }
    expected.append(*chunk);
    absl::string_view view(*chunk);
    payload.Append(
        absl::MakeCordFromExternal(view, [chunk = std::move(chunk)] {}));
  }

  ASSERT_FALSE(payload.TryFlat().has_value());
  ASSERT_EQ(payload.size(), expected.size());
  size_t num_chunks = 0;
  for (absl::string_view chunk : payload.Chunks()) {
    (void)chunk;
    ++num_chunks;
  }
  ASSERT_EQ(num_chunks, kNumChunks);

  auto store = OpenObjectStore("auto", "multi_chunk_write/");
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto write_stamp,
      kvstore::Write(store, "payload.bin", std::move(payload)).result());
  EXPECT_FALSE(
      tensorstore::StorageGeneration::IsUnknown(write_stamp.generation));
  EXPECT_FALSE(
      tensorstore::StorageGeneration::IsNoValue(write_stamp.generation));

  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto read_res, kvstore::Read(store, "payload.bin").result());
  ASSERT_EQ(read_res.state, kvstore::ReadResult::kValue);
  EXPECT_EQ(read_res.stamp.generation, write_stamp.generation);
  EXPECT_EQ(std::string(read_res.value), expected);

  TENSORSTORE_ASSERT_OK(kvstore::Delete(store, "payload.bin"));
}

TEST(GcsObjectStoreFfiE2eTest, MultiStripeChunkedReadRoundtrip) {
  REQUIRE_FFI_LIB_OR_SKIP();
  // 5 MiB + 17 bytes exceeds the default 2 MiB read stripe size so ABI 1.3
  // exercises multi-stripe zero-copy chunked reads end-to-end.
  constexpr size_t kSize = 5 * 1024 * 1024 + 17;
  std::string expected(kSize, '\0');
  for (size_t i = 0; i < kSize; ++i) {
    expected[i] = static_cast<char>((i * 41 + 11) & 0xff);
  }
  auto store = OpenObjectStore("auto", "multi_stripe_read/");
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto write_stamp,
      kvstore::Write(store, "big.bin", absl::Cord(expected)).result());
  TENSORSTORE_ASSERT_OK_AND_ASSIGN(
      auto read_res, kvstore::Read(store, "big.bin").result());
  ASSERT_EQ(read_res.state, kvstore::ReadResult::kValue);
  EXPECT_EQ(read_res.stamp.generation, write_stamp.generation);
  EXPECT_EQ(std::string(read_res.value), expected);
  // Keep only a tail sub-slice after releasing the full Cord to confirm
  // shared external buffer ownership survives partial release.
  absl::Cord tail = read_res.value.Subcord(kSize - 4096, 4096);
  read_res = {};
  EXPECT_EQ(std::string(tail), expected.substr(kSize - 4096, 4096));
  TENSORSTORE_ASSERT_OK(kvstore::Delete(store, "big.bin"));
}

}  // namespace
