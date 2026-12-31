// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/domains/server/signal_handler.h>
#include <dftracer/utils/domains/server/tcp_listener.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <doctest/doctest.h>
#include <sockets.h>
#include <testing_runtime.h>
#include <unix_process.h>

#include <csignal>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

namespace {

dstd::ScopedSocket client_of(dstd::NativeSocket listener) {
    dstd::ScopedSocket client = dftu_utils_test::tcp_socket();
    REQUIRE(dftu_utils_test::connect_to(client.get(),
                                        dftu_utils_test::port_of(listener)));
    return client;
}

bool is_socket(dstd::NativeSocket socket) {
    int kind = 0;
    socklen_t size = sizeof(kind);
    return ::getsockopt(socket, SOL_SOCKET, SO_TYPE,
                        reinterpret_cast<char*>(&kind), &size) == 0;
}

}  // namespace

TEST_CASE("a signal ends an idle connection before the scope is joined") {
    install_signal_handlers();
    for (int round = 0; round < 50; ++round) {
        g_shutdown_requested.store(false);
        dstd::Optional<TcpListener> listener;
        listener.emplace("127.0.0.1", std::uint16_t{0});
        REQUIRE(listener->start().has_value());

        dstd::ScopedSocket client = client_of(listener->fd());
        dstd::Thread stopper([&] {
            char byte;
            CHECK(::recv(client.get(), &byte, 1, 0) == 1);
            std::raise(SIGTERM);
            CHECK(::recv(client.get(), &byte, 1, 0) == 0);
        });

        dstd::NativeSocket served = dstd::INVALID_SOCKET_HANDLE;
        bool closed = false;
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            coro::Scope connections;
            auto serve =
                [&served](dstd::NativeSocket socket) -> coro::CoroTask<void> {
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
            closed = !is_socket(served);
            listener.reset();
        });
        stopper.join();
        CHECK(served != dstd::INVALID_SOCKET_HANDLE);
        CHECK(closed);
    }
    g_shutdown_requested.store(false);
}
