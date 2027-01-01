// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/domains/server/http_connection.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/socket.h>

#include <cstring>

#ifdef __linux__
#include <malloc.h>  // malloc_trim
#endif

namespace dftracer::utils::domains::server {

namespace {

coro::CoroTask<bool> send_text(dstd::NativeSocket fd, dstd::StringView text,
                               dstd::StringView rest = {}) {
    const dstd::StringView pieces[] = {text, rest};
    auto sent = co_await runtime::io::send_all(
        fd, dstd::Span<const dstd::StringView>(pieces, 2));
    co_return sent.has_value();
}

}  // namespace

coro::CoroTask<void> handle_connection(dstd::NativeSocket client_fd,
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
            const dstd::Span<char> rest(buf + buf_used, BUF_SIZE - buf_used);
            auto got = co_await runtime::io::receive(client_fd, rest);
            if (!got || *got == 0) break;
            buf_used += *got;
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
                co_await send_text(client_fd, out);
                break;
            }
            continue;
        }
        if (parsed < 0) {
            auto resp = HttpResponse::bad_request("Malformed HTTP request");
            auto out = resp.serialize();
            co_await send_text(client_fd, out);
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
            bool sent = co_await send_text(client_fd, hdrs);
            if (sent) {
                char hex[24];
                dstd::Vector<dstd::StringView> pieces;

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

                    pieces.clear();
                    pieces.reserve(chunk->views.size() * 2 + 2);
                    pieces.push_back(dstd::StringView(hex, hex_size));
                    for (const auto& sv : chunk->views) {
                        pieces.push_back(sv);
                        pieces.push_back("\n");
                    }
                    pieces.push_back("\r\n");

                    auto written =
                        co_await runtime::io::send_all(client_fd, pieces);
                    if (!written) {
                        DFTRACER_UTILS_LOG_ERROR(
                            "Streaming write failed; closing connection");
                        sent = false;
                        break;
                    }
                }
            }
            if (sent) sent = co_await send_text(client_fd, "0\r\n\r\n");
            if (!sent) {
                token.cancel();
                break;
            }
        } else {
            const auto head = resp.serialize_headers();
            const bool sent = co_await send_text(client_fd, head, resp.body);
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

#ifdef __linux__
    // Return freed heap pages to the OS.  Each request may decompress
    // large gzip buffers and build sizeable JSON responses; without
    // this call glibc's ptmalloc2 keeps those arenas mapped, causing
    // RSS to grow monotonically.
    ::malloc_trim(0);
#endif
}

}  // namespace dftracer::utils::domains::server