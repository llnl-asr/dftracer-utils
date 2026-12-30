// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/domains/server/http_connection.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <sys/uio.h>

#include <cstring>

#ifdef __linux__
#include <malloc.h>  // malloc_trim
#endif

namespace dftracer::utils::domains::server {

namespace {

// One send may take only a part of the bytes, so it repeats until all are out.
coro::CoroTask<bool> send_all(int fd, dstd::StringView bytes) {
    while (!bytes.empty()) {
        const ssize_t sent =
            co_await runtime::io::send(fd, bytes.data(), bytes.size(), 0);
        if (sent <= 0) co_return false;
        bytes.remove_prefix(static_cast<std::size_t>(sent));
    }
    co_return true;
}

}  // namespace

coro::CoroTask<void> handle_connection(int client_fd,
                                       struct sockaddr_in /*addr*/,
                                       Router& router) {
    // 8 KiB receive buffer. For HTTP/1.1 GET requests this is plenty.
    // Requests larger than this are rejected as "too large".
    constexpr std::size_t BUF_SIZE = 8192;
    char buf[BUF_SIZE];
    std::size_t buf_used = 0;
    // Bytes left in buf by a pipelined request are parsed before any recv.
    bool need_data = true;

    while (true) {
        if (need_data) {
            ssize_t n = co_await runtime::io::recv(client_fd, buf + buf_used,
                                                   BUF_SIZE - buf_used, 0);
            if (n <= 0) break;  // Connection closed or error
            buf_used += static_cast<std::size_t>(n);
        }
        need_data = true;

        // Try to parse a complete request.
        HttpRequest req;
        int parsed = req.parse(dstd::StringView(buf, buf_used));
        if (parsed == -2) {
            // Incomplete — need more data.
            if (buf_used >= BUF_SIZE) {
                // Buffer full but still no complete request.
                auto resp = HttpResponse::bad_request("Request too large");
                auto out = resp.serialize();
                co_await send_all(client_fd, out);
                break;
            }
            continue;
        }
        if (parsed < 0) {
            auto resp = HttpResponse::bad_request("Malformed HTTP request");
            auto out = resp.serialize();
            co_await send_all(client_fd, out);
            break;
        }

        // Route and handle. Register a cancellation token keyed by the
        // client-supplied request id so a separate cancel request can reach it.
        dstd::String req_id(req.header("x-request-id"));
        CancelToken token =
            CancelRegistry::instance().create(req_id, client_fd);
        req.cancel_token = token;

        // Remove the registration on every exit path, so a client-controlled
        // req_id cannot leak a CancelState for the process lifetime.
        auto cancel_guard =
            dstd::defer([&] { CancelRegistry::instance().remove(req_id); });

        HttpResponse resp = co_await router.handle(req);
        if (resp.is_streaming()) {
            auto hdrs = resp.serialize_headers();
            bool sent = co_await send_all(client_fd, hdrs);
            if (sent) {
                static constexpr char NEWLINE_CH = '\n';
                static constexpr char crlf[] = "\r\n";
                char hex[24];
                dstd::Vector<struct iovec> iovs;

                for (;;) {
                    auto chunk = co_await resp.stream->next();
                    if (!chunk) break;
                    if (chunk->views.empty()) continue;

                    std::size_t payload_size = 0;
                    for (const auto& sv : chunk->views) {
                        payload_size += sv.size() + 1;
                    }

                    const std::size_t hex_size =
                        dstd::fmt_to<"{:x}\r\n">(hex, sizeof(hex), payload_size)
                            .size;

                    iovs.clear();
                    iovs.reserve(chunk->views.size() * 2 + 2);
                    iovs.push_back({hex, hex_size});
                    for (const auto& sv : chunk->views) {
                        iovs.push_back(
                            {const_cast<char*>(sv.data()), sv.size()});
                        iovs.push_back({const_cast<char*>(&NEWLINE_CH), 1});
                    }
                    iovs.push_back({const_cast<char*>(crlf), 2});

                    auto rc = co_await runtime::io::writev_all(
                        client_fd, iovs.data(), static_cast<int>(iovs.size()));
                    if (rc < 0) {
                        DFTRACER_UTILS_LOG_ERROR(
                            "Streaming write failed; closing connection");
                        sent = false;
                        break;
                    }
                }
            }
            if (sent) sent = co_await send_all(client_fd, "0\r\n\r\n");
            if (!sent) {
                token.cancel();
                break;
            }
        } else {
            auto out = resp.serialize();
            const bool sent = co_await send_all(client_fd, out);
            if (!sent) break;
        }

        // Decide before the shift: req holds views into buf.
        const bool keep_alive =
            req.minor_version != 0 && !req.has_header("connection", "close");

        // Consume parsed bytes; shift any remaining data.
        auto consumed = static_cast<std::size_t>(parsed);
        if (consumed < buf_used) {
            std::memmove(buf, buf + consumed, buf_used - consumed);
            buf_used -= consumed;
            need_data = false;
        } else {
            buf_used = 0;
        }

        if (!keep_alive) break;
    }

    // Note: the caller (tcp_listener) is responsible for closing
    // client_fd via runtime::io::close() after this coroutine returns.

#ifdef __linux__
    // Return freed heap pages to the OS.  Each request may decompress
    // large gzip buffers and build sizeable JSON responses; without
    // this call glibc's ptmalloc2 keeps those arenas mapped, causing
    // RSS to grow monotonically.
    ::malloc_trim(0);
#endif
}

}  // namespace dftracer::utils::domains::server