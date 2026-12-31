// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arpa/inet.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/scoped_fd.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <testing_runtime.h>
#include <unix_process.h>

#include <atomic>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::runtime;

namespace {

std::uint16_t port_of(int socket) {
    struct sockaddr_in name{};
    socklen_t size = sizeof(name);
    REQUIRE(::getsockname(socket, reinterpret_cast<struct sockaddr*>(&name),
                          &size) == 0);
    return ntohs(name.sin_port);
}

dstd::ScopedFd connect_to(std::uint16_t port) {
    dstd::ScopedFd client(::socket(AF_INET, SOCK_STREAM, 0));
    struct sockaddr_in name{};
    name.sin_family = AF_INET;
    name.sin_port = htons(port);
    name.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    REQUIRE(::connect(client.get(), reinterpret_cast<struct sockaddr*>(&name),
                      sizeof(name)) == 0);
    return client;
}

dstd::String read_to_end(int socket) {
    dstd::String out;
    char buffer[8192];
    ssize_t got;
    while ((got = ::read(socket, buffer, sizeof(buffer))) > 0)
        out.append(buffer, static_cast<std::size_t>(got));
    return out;
}

}  // namespace

TEST_CASE("a listener names a wrong address and a taken port") {
    for (const dstd::StringView address :
         {dstd::StringView("localhost"), dstd::StringView("0.0.0.0\0x", 9)}) {
        auto wrong = io::listen_tcp(address, 0);
        REQUIRE_FALSE(wrong.has_value());
        CHECK(wrong.error().is(dstd::Condition::InvalidArgument));
    }

    auto first = io::listen_tcp("127.0.0.1", 0);
    REQUIRE(first.has_value());
    auto second = io::listen_tcp("127.0.0.1", port_of(first->get()));
    REQUIRE_FALSE(second.has_value());
    CHECK(second.error().message().find("127.0.0.1") != dstd::StringView::npos);
}

TEST_CASE("an empty address listens on every one") {
    for (const char* address : {"", "0.0.0.0"}) {
        auto listener = io::listen_tcp(address, 0);
        REQUIRE(listener.has_value());
        CHECK(connect_to(port_of(listener->get())).valid());
    }
}

TEST_CASE("a listener that another thread ends stops the wait") {
    auto listener = io::listen_tcp("127.0.0.1", 0);
    REQUIRE(listener.has_value());
    const int socket = listener->get();
    std::atomic<bool> waiting{false};
    dstd::Thread closer([&] {
        waiting.wait(false);
        ::usleep(100000);
        io::interrupt(socket);
        listener->reset();
    });
    bool failed = false;
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        waiting.store(true);
        waiting.notify_one();
        auto connection = co_await io::accept_connection(socket);
        failed = !connection.has_value();
    });
    closer.join();
    CHECK(failed);
}

TEST_CASE("a connection gets every byte in both directions") {
    auto listener = io::listen_tcp("127.0.0.1", 0);
    REQUIRE(listener.has_value());

    // More pieces than one system call takes, and more bytes than the socket
    // buffers hold, so a send stops in the middle of a piece.
    dstd::Vector<dstd::String> texts;
    dstd::Vector<dstd::StringView> pieces;
    dstd::String all;
    for (int i = 0; i < 5000; ++i) {
        texts.push_back(dstd::to_string(i) + dstd::String(i % 3000, 'x'));
        all += texts.back();
    }
    for (const auto& text : texts) {
        pieces.push_back(text);
        pieces.push_back("");
    }

    dstd::String answer;
    dstd::Thread client([&, port = port_of(listener->get())] {
        dstd::ScopedFd socket = connect_to(port);
        (void)!::write(socket.get(), "hello", 5);
        ::shutdown(socket.get(), SHUT_WR);
        answer = read_to_end(socket.get());
    });

    dstd::String request;
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        auto connection = co_await io::accept_connection(listener->get());
        CHECK(connection.has_value());
        if (!connection) co_return;
        char buffer[3];
        for (;;) {
            auto got = co_await io::receive(connection->get(), buffer);
            CHECK(got.has_value());
            if (!got || *got == 0) break;
            request.append(buffer, *got);
        }
        auto nothing = co_await io::send_all(connection->get(), {});
        CHECK(nothing.has_value());
        auto sent = co_await io::send_all(connection->get(), pieces);
        CHECK(sent.has_value());
    });
    client.join();
    CHECK(request == "hello");
    CHECK(answer.size() == all.size());
    CHECK((answer == all));
}

TEST_CASE("a send to a closed peer is an error and no signal") {
    auto listener = io::listen_tcp("127.0.0.1", 0);
    REQUIRE(listener.has_value());
    connect_to(port_of(listener->get())).reset();

    bool failed = false;
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        auto connection = co_await io::accept_connection(listener->get());
        CHECK(connection.has_value());
        if (!connection) co_return;
        const dstd::String text(1 << 16, 'x');
        const dstd::StringView piece[] = {text};
        for (int i = 0; i < 1000 && !failed; ++i) {
            auto sent = co_await io::send_all(connection->get(), piece);
            failed = !sent.has_value();
        }
    });
    CHECK(failed);
}

TEST_CASE("a send on a socket of the caller raises no signal") {
    int pair[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    const dstd::ScopedFd one(pair[0]);
    dstd::ScopedFd(pair[1]).reset();
    bool failed = false;
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        const dstd::StringView empty[] = {""};
        auto nothing = co_await io::send_all(one.get(), empty);
        CHECK(nothing.has_value());
        const dstd::StringView piece[] = {"x"};
        auto sent = co_await io::send_all(one.get(), piece);
        failed = !sent.has_value();
    });
    CHECK(failed);
}

TEST_CASE("an interrupt ends a receive that waits, and the socket stays open") {
    int pair[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    const dstd::ScopedFd one(pair[0]);
    const dstd::ScopedFd other(pair[1]);
    std::atomic<bool> waiting{false};
    dstd::Thread stopper([&] {
        waiting.wait(false);
        ::usleep(50000);
        io::interrupt(one.get());
    });
    std::size_t received = 1;
    dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
        waiting.store(true);
        waiting.notify_one();
        char byte[1];
        auto got = co_await io::receive(one.get(), byte);
        if (got) received = *got;
    });
    stopper.join();
    CHECK(received == 0);
    CHECK(::fcntl(one.get(), F_GETFD) != -1);
    CHECK(io::peer_has_closed(other.get()));
}

TEST_CASE("a probe sees that the peer left and takes no bytes") {
    int pair[2];
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    const dstd::ScopedFd one(pair[0]);
    dstd::ScopedFd other(pair[1]);
    CHECK_FALSE(io::peer_has_closed(one.get()));
    REQUIRE(::write(other.get(), "x", 1) == 1);
    CHECK_FALSE(io::peer_has_closed(one.get()));
    other.reset();
    // The byte that the peer sent before is still there.
    CHECK_FALSE(io::peer_has_closed(one.get()));
    char byte = 0;
    CHECK(::read(one.get(), &byte, 1) == 1);
    CHECK(byte == 'x');
    CHECK(io::peer_has_closed(one.get()));
}

TEST_CASE("only the text of an IPv4 address is one") {
    for (const dstd::StringView good :
         {dstd::StringView("127.0.0.1"), dstd::StringView("255.255.255.255")})
        CHECK(io::is_ipv4_address(good));
    for (const dstd::StringView bad :
         {dstd::StringView(""), dstd::StringView("localhost"),
          dstd::StringView("256.0.0.1"), dstd::StringView("1.2.3"),
          dstd::StringView("::1"), dstd::StringView("127.0.0.1\0", 10),
          dstd::StringView("127.0.0.1.127.0.0.1")})
        CHECK_FALSE(io::is_ipv4_address(bad));
}

TEST_CASE("the names of the machine hold the host name and its first part") {
    char host[256] = {};
    REQUIRE(::gethostname(host, sizeof(host) - 1) == 0);
    const auto names = io::machine_names(false);
    REQUIRE(names.size() == 2);
    CHECK(names[0] == host);
    CHECK(names[1] == names[0].substr(0, names[0].find('.')));
}
