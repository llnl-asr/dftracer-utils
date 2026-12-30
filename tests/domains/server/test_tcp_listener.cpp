// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arpa/inet.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/domains/server/signal_handler.h>
#include <dftracer/utils/domains/server/tcp_listener.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/scoped_fd.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <testing_runtime.h>
#include <unistd.h>

#include <csignal>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

namespace {

dstd::ScopedFd connect_to(int listener) {
    struct sockaddr_in name{};
    socklen_t size = sizeof(name);
    REQUIRE(::getsockname(listener, reinterpret_cast<struct sockaddr*>(&name),
                          &size) == 0);
    dstd::ScopedFd client(::socket(AF_INET, SOCK_STREAM, 0));
    REQUIRE(::connect(client.get(), reinterpret_cast<struct sockaddr*>(&name),
                      size) == 0);
    return client;
}

}  // namespace

TEST_CASE("a signal ends an idle connection before the scope is joined") {
    install_signal_handlers();
    for (int round = 0; round < 50; ++round) {
        g_shutdown_requested.store(false);
        dstd::Optional<TcpListener> listener;
        listener.emplace("127.0.0.1", std::uint16_t{0});
        REQUIRE(listener->start().has_value());
        g_listen_fd.store(listener->fd());

        dstd::ScopedFd client = connect_to(listener->fd());
        dstd::Thread stopper([&] {
            char byte;
            CHECK(::read(client.get(), &byte, 1) == 1);
            std::raise(SIGTERM);
            CHECK(::read(client.get(), &byte, 1) == 0);
        });

        int served = -1;
        bool closed = false;
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            coro::Scope connections;
            auto serve = [&served](int socket) -> coro::CoroTask<void> {
                served = socket;
                const dstd::StringView hello[] = {"x"};
                auto sent = co_await runtime::io::send_all(socket, hello);
                CHECK(sent.has_value());
                char byte[1];
                auto got = co_await runtime::io::receive(socket, byte);
                CHECK((got.has_value() && *got == 0));
            };
            co_await listener->accept_loop(connections, serve);
            co_await connections.join();
            closed = ::fcntl(served, F_GETFD) == -1;
            listener.reset();
        });
        stopper.join();
        CHECK(served >= 0);
        CHECK(closed);
    }
    g_shutdown_requested.store(false);
}
