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
#include <sockets.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <algorithm>
#include <cstddef>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

namespace {

// Closes `peer` before the first line when there is one.
HttpResponse::StreamGenerator one_line(dstd::ScopedSocket* peer) {
    static constexpr dstd::StringView LINE[] = {"line"};
    if (peer != nullptr) peer->reset();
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
    dftu_utils_test::SocketPair ends;

    // Both ends hold the whole input, so the write below never blocks.
    const int buffer_size = 1 << 20;
    dftu_utils_test::set_option(ends.client.get(), SO_SNDBUF, buffer_size);
    dftu_utils_test::set_option(ends.server.get(), SO_RCVBUF, buffer_size);

    Router router;
    router.get("/a",
               [](const HttpRequest&,
                  const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok("a");
               });

    REQUIRE(dftu_utils_test::send_text(ends.client.get(), pipelined));
    ::shutdown(ends.client.get(), dftu_utils_test::NO_MORE_SENDS);

    dftu_utils_test::run_here(handle_connection(ends.server.get(), router));
    // A close with input that nobody read would drop what the client has not
    // read yet.
    ::shutdown(ends.server.get(), dftu_utils_test::NO_MORE_SENDS);

    dstd::String out;
    while (dftu_utils_test::receive_some(ends.client.get(), out)) {
    }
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
    dftu_utils_test::SocketPair ends;

    Router router;
    router.get("/a",
               [](const HttpRequest&,
                  const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok("a");
               });

    // The client keeps its write side open until it has both responses, so a
    // server that waits for more input before it parses the second request
    // leaves the client to time out.
    REQUIRE(
        dftu_utils_test::set_time_limit(ends.client.get(), SO_RCVTIMEO, 3000));

    dstd::String out;
    dstd::Thread client([&] {
        const dstd::StringView both =
            "GET /a HTTP/1.1\r\nHost: localhost\r\n\r\n"
            "GET /a HTTP/1.1\r\nHost: localhost\r\n\r\n";
        if (!dftu_utils_test::send_text(ends.client.get(), both)) return;
        while (count_of(out, "HTTP/1.1 200") < 2 &&
               dftu_utils_test::receive_some(ends.client.get(), out)) {
        }
        ::shutdown(ends.client.get(), dftu_utils_test::NO_MORE_SENDS);
    });

    dftu_utils_test::run_here(handle_connection(ends.server.get(), router));
    client.join();
    CHECK(count_of(out, "HTTP/1.1 200") == 2);
}

TEST_CASE("a body is sent when a copy of it gets no memory") {
    constexpr std::size_t MIB = std::size_t{1} << 20;
    constexpr std::size_t BODY = 16 * MIB;
    dftu_utils_test::SocketPair ends;

    Router router;
    dstd::String body(BODY, 'b');
    router.get("/big",
               [&body](const HttpRequest&,
                       const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   co_return HttpResponse::ok(std::move(body));
               });
    const dstd::StringView request =
        "GET /big HTTP/1.1\r\nConnection: close\r\n\r\n";
    REQUIRE(dftu_utils_test::send_text(ends.client.get(), request));

    std::size_t body_bytes = 0;
    dstd::Thread client([&] {
        dstd::String part;
        while (dftu_utils_test::receive_some(ends.client.get(), part)) {
            body_bytes += static_cast<std::size_t>(
                std::count(part.begin(), part.end(), 'b'));
            part.clear();
        }
    });
    {
        memory::detail::trim(memory::detail::Mode::All);
        const CapGuard cap(cap_for(memory::detail::backed_total() + 4 * MIB));
        dftu_utils_test::run_here(handle_connection(ends.server.get(), router));
    }
    ends.server.reset();
    client.join();
    CHECK(body_bytes == BODY);
}

TEST_CASE("a stream that cannot be sent ends the connection") {
    dftu_utils_test::ignore_broken_pipes();
    bool headers_sent = false;
    SUBCASE("the client is gone before the headers") {}
    SUBCASE("the client leaves before the first line") { headers_sent = true; }
    dftu_utils_test::SocketPair ends;
    int answered = 0;
    Router router;
    router.get("/stream",
               [&](const HttpRequest&,
                   const QueryParams&) -> coro::CoroTask<HttpResponse> {
                   auto lines = one_line(headers_sent ? &ends.client : nullptr);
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
    REQUIRE(dftu_utils_test::send_text(ends.client.get(), both));
    if (!headers_sent) ends.client.reset();

    dftu_utils_test::run_here(handle_connection(ends.server.get(), router));
    CHECK(answered == 0);
}

TEST_CASE("an answer larger than the socket buffer arrives whole") {
    dftu_utils_test::ignore_broken_pipes();
    dftu_utils_test::SocketPair ends;
    // Without O_NONBLOCK a send waits for the peer and never takes a part.
    REQUIRE(dftu_utils_test::stop_blocking(ends.server.get()));
    REQUIRE(
        dftu_utils_test::set_time_limit(ends.client.get(), SO_RCVTIMEO, 30000));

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
    REQUIRE(dftu_utils_test::send_text(ends.client.get(), request));

    dstd::String out;
    dstd::Thread client([&] {
        while (dftu_utils_test::receive_some(ends.client.get(), out)) {
        }
        // A server that still sends must fail, not wait for ever.
        ::shutdown(ends.client.get(), dftu_utils_test::NO_MORE_BYTES);
    });

    ExecutorConfig config;
    config.thread_count = 2;
    config.io_backend_type = runtime::io::IoBackendType::Threadpool;
    Runtime rt(config);
    dftu_utils_test::ok(
        rt.submit(handle_connection(ends.server.get(), router), "large")
            .wait());
    rt.shutdown();
    ::shutdown(ends.server.get(), dftu_utils_test::NO_MORE_BYTES);
    client.join();

    const auto start = out.find("\r\n\r\n");
    REQUIRE(start != dstd::String::npos);
    CHECK(out.size() - start - 4 == body.size());
    CHECK(out.substr(start + 4) == body);
}
