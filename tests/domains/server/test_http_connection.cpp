// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/domains/server/http_connection.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <unistd.h>

#include <algorithm>
#include <csignal>
#include <cstddef>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

namespace {

// Closes `peer` before the first line when it is a descriptor.
HttpResponse::StreamGenerator one_line(int peer) {
    static constexpr dstd::StringView LINE[] = {"line"};
    if (peer >= 0) ::close(peer);
    const HttpResponse::StreamChunk chunk{LINE};
    co_yield chunk;
}

std::size_t count_of(dstd::StringView text, dstd::StringView needle) {
    std::size_t n = 0;
    for (std::size_t pos = text.find(needle); pos != dstd::StringView::npos;
         pos = text.find(needle, pos + needle.size())) {
        ++n;
    }
    return n;
}

// Sends the pipelined bytes at once, runs the connection to its end and gives
// everything the server wrote back.
dstd::String serve(dstd::StringView pipelined) {
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);

    // Both ends hold the whole input, so the write below never blocks.
    const int buffer_size = 1 << 20;
    ::setsockopt(fds[1], SOL_SOCKET, SO_SNDBUF, &buffer_size,
                 sizeof(buffer_size));
    ::setsockopt(fds[0], SOL_SOCKET, SO_RCVBUF, &buffer_size,
                 sizeof(buffer_size));

    Router router;
    router.get("/a",
               [](const HttpRequest&,
                  const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok("a");
               });

    REQUIRE(::write(fds[1], pipelined.data(), pipelined.size()) ==
            static_cast<ssize_t>(pipelined.size()));
    ::shutdown(fds[1], SHUT_WR);

    dftu_utils_test::run_here(handle_connection(fds[0], router));
    ::close(fds[0]);

    dstd::String out;
    char chunk[4096];
    ssize_t n;
    while ((n = ::read(fds[1], chunk, sizeof(chunk))) > 0) {
        out.append(chunk, static_cast<std::size_t>(n));
    }
    ::close(fds[1]);
    return out;
}

// The receive buffer holds 8 KiB, so the filler keeps the first read short of
// the whole input: the server reads the rest only if it keeps the connection.
dstd::String pipelined_with_filler(dstd::StringView first) {
    dstd::String all(first);
    all += "GET /a?padding=0123456789 HTTP/1.1\r\nHost: localhost\r\n\r\n";
    all += "GET /a HTTP/1.1\r\nX-Pad: ";
    all.append(9000, 'x');
    all += "\r\n\r\n";
    return all;
}

}  // namespace

TEST_CASE("Connection: close ends the connection after the first response") {
    auto out = serve(pipelined_with_filler(
        "GET /a HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"));
    CHECK(count_of(out, "HTTP/1.1 200") == 1);
}

TEST_CASE("pipelined keep-alive requests are served") {
    auto out = serve(
        pipelined_with_filler("GET /a HTTP/1.1\r\nHost: localhost\r\n\r\n"));
    CHECK(count_of(out, "HTTP/1.1 200") == 2);
}

TEST_CASE("two keep-alive requests in one write are both answered") {
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);

    Router router;
    router.get("/a",
               [](const HttpRequest&,
                  const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok("a");
               });

    // The client keeps its write side open until it has both responses, so a
    // server that waits for more input before it parses the second request
    // leaves the client to time out.
    struct timeval timeout{};
    timeout.tv_sec = 3;
    REQUIRE(::setsockopt(fds[1], SOL_SOCKET, SO_RCVTIMEO, &timeout,
                         sizeof(timeout)) == 0);

    dstd::String out;
    dstd::Thread client([&] {
        const dstd::StringView both =
            "GET /a HTTP/1.1\r\nHost: localhost\r\n\r\n"
            "GET /a HTTP/1.1\r\nHost: localhost\r\n\r\n";
        if (::write(fds[1], both.data(), both.size()) !=
            static_cast<ssize_t>(both.size()))
            return;
        char chunk[4096];
        while (count_of(out, "HTTP/1.1 200") < 2) {
            const ssize_t n = ::read(fds[1], chunk, sizeof(chunk));
            if (n <= 0) break;
            out.append(chunk, static_cast<std::size_t>(n));
        }
        ::shutdown(fds[1], SHUT_WR);
    });

    dftu_utils_test::run_here(handle_connection(fds[0], router));
    client.join();
    ::close(fds[0]);
    ::close(fds[1]);
    CHECK(count_of(out, "HTTP/1.1 200") == 2);
}

TEST_CASE("a body is sent when a copy of it gets no memory") {
    constexpr std::size_t MIB = std::size_t{1} << 20;
    constexpr std::size_t BODY = 16 * MIB;
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);

    Router router;
    dstd::String body(BODY, 'b');
    router.get("/big",
               [&body](const HttpRequest&,
                       const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok(std::move(body));
               });
    const dstd::StringView request =
        "GET /big HTTP/1.1\r\nConnection: close\r\n\r\n";
    REQUIRE(::write(fds[1], request.data(), request.size()) ==
            static_cast<ssize_t>(request.size()));

    std::size_t body_bytes = 0;
    dstd::Thread client([&] {
        char chunk[1 << 16];
        ssize_t n;
        while ((n = ::read(fds[1], chunk, sizeof(chunk))) > 0)
            body_bytes +=
                static_cast<std::size_t>(std::count(chunk, chunk + n, 'b'));
    });
    {
        memory::detail::trim(memory::detail::Mode::All);
        const CapGuard cap(cap_for(memory::detail::backed_total() + 4 * MIB));
        dftu_utils_test::run_here(handle_connection(fds[0], router));
    }
    ::close(fds[0]);
    client.join();
    ::close(fds[1]);
    CHECK(body_bytes == BODY);
}

TEST_CASE("a stream that cannot be sent ends the connection") {
    std::signal(SIGPIPE, SIG_IGN);
    bool headers_sent = false;
    SUBCASE("the client is gone before the headers") {}
    SUBCASE("the client leaves before the first line") { headers_sent = true; }
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    int answered = 0;
    Router router;
    router.get("/stream",
               [&](const HttpRequest&,
                   const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   auto lines = one_line(headers_sent ? fds[1] : -1);
                   co_return HttpResponse::streaming(
                       dstd::make_unique<HttpResponse::StreamGenerator>(
                           std::move(lines)));
               });
    router.get("/a",
               [&answered](const HttpRequest&,
                           const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   ++answered;
                   co_return HttpResponse::ok("a");
               });
    const dstd::StringView both =
        "GET /stream HTTP/1.1\r\n\r\nGET /a HTTP/1.1\r\n\r\n";
    REQUIRE(::write(fds[1], both.data(), both.size()) ==
            static_cast<ssize_t>(both.size()));
    if (!headers_sent) ::close(fds[1]);

    dftu_utils_test::run_here(handle_connection(fds[0], router));
    ::close(fds[0]);
    CHECK(answered == 0);
}

TEST_CASE("an answer larger than the socket buffer arrives whole") {
    std::signal(SIGPIPE, SIG_IGN);
    int fds[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    // Without O_NONBLOCK a send waits for the peer and never takes a part.
    REQUIRE(::fcntl(fds[0], F_SETFL, O_NONBLOCK) == 0);
    struct timeval timeout{};
    timeout.tv_sec = 30;
    REQUIRE(::setsockopt(fds[1], SOL_SOCKET, SO_RCVTIMEO, &timeout,
                         sizeof(timeout)) == 0);

    dstd::String body;
    while (body.size() < (4u << 20)) body += dstd::to_string(body.size());
    Router router;
    router.get("/large",
               [&body](const HttpRequest&,
                       const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok(body);
               });

    const dstd::StringView request =
        "GET /large HTTP/1.1\r\nConnection: close\r\n\r\n";
    REQUIRE(::write(fds[1], request.data(), request.size()) ==
            static_cast<ssize_t>(request.size()));

    dstd::String out;
    dstd::Thread client([&] {
        char chunk[65536];
        ssize_t n;
        while ((n = ::read(fds[1], chunk, sizeof(chunk))) > 0)
            out.append(chunk, static_cast<std::size_t>(n));
        // A server that still sends must fail, not wait for ever.
        ::shutdown(fds[1], SHUT_RDWR);
    });

    ExecutorConfig config;
    config.thread_count = 2;
    config.io_backend_type = runtime::io::IoBackendType::Threadpool;
    Runtime rt(config);
    dftu_utils_test::ok(
        rt.submit(handle_connection(fds[0], router), "large").wait());
    rt.shutdown();
    ::shutdown(fds[0], SHUT_RDWR);
    client.join();
    ::close(fds[0]);
    ::close(fds[1]);

    const auto start = out.find("\r\n\r\n");
    REQUIRE(start != dstd::String::npos);
    CHECK(out.size() - start - 4 == body.size());
    CHECK(out.substr(start + 4) == body);
}
